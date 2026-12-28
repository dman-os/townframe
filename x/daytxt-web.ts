#!/usr/bin/env node

// Build and serve the `daytxt_web` shell (ADR 018 migration steps 6–7): the shared
// composition plus every package in `packages/index.json`. Each entry's manifest is the
// sidecar `<name>.manifest.json` beside the component (STAND-IN until `big_cartridges` delivers
// manifests) and is pinned with the BLAKE3 digest of the component bytes; the shell fetches a
// package only when an instance activates and verifies the digest before `wcmp` compiles it.
//
//   node x/daytxt-web.ts               build, then serve on HOST:PORT
//   node x/daytxt-web.ts --build       build only
//   node x/daytxt-web.ts --ui          rebuild all but the node, for a running server
//   node x/daytxt-web.ts --serve-only  serve an already-built site on HOST:PORT

import { rm } from "node:fs/promises";
import {
  contentSecurityPolicy,
  relaySources,
  webRelayUrl,
} from "./daytxt-csp.ts";
import { prepareDaytxtPackages } from "./daytxt-packages.ts";
import { serve, siteFile, startFixture } from "./serve.ts";
import { $, output, root, run } from "./utils.ts";

const buildOnly = process.argv.includes("--build");
const serveOnly = process.argv.includes("--serve-only");
// Rebuilds the shell and the guest packages, the shell in a light profile, into the site a full
// build made. For work on a page: the node and the relay do not change with it, and they are most of
// a full build. A running server serves the result on the next load.
const uiOnly = process.argv.includes("--ui");

// Web builds resolve features in isolation; workspace unification would pull the desktop
// renderer's native-tls into wasm32. See CONTRIBUTING.md on `resolver.feature-unification`.
const isolated = ["--config", 'resolver.feature-unification="selected"'];

const metadata = JSON.parse(
  await output($`cargo metadata --locked --no-deps --format-version 1`),
);
const target: string = metadata.target_directory;
const site = `${target}/daytxt_web/site`;
// `x/daytxt-site.ts` assembles the site: this script and the `daytxt-web` Nix package both run it.
const assemble = [process.execPath, "x/daytxt-site.ts"];
const built = `${target}/wasm32-unknown-unknown`;

if (uiOnly) {
  const packageDirectory = (
    await prepareDaytxtPackages({ testFixtures: false })
  )["DAYTXT_PACKAGE_DIR"];
  await run(
    $`cargo build --locked ${isolated} -p daytxt_web --bin daytxt_web --target wasm32-unknown-unknown --profile wasm-ui`,
  );
  await run(
    $`${assemble} --shell-only --wasm ${built}/wasm-ui/daytxt_web.wasm --packages ${packageDirectory} --out ${site}`,
  );
} else if (!serveOnly) {
  // Only e2e builds include the trapper and the supplier/cards pair. Playwright sets
  // DAYTXT_WEB_TRAPPER=1; a plain serve never packages these test guests.
  const packageDirectory = (
    await prepareDaytxtPackages({
      testFixtures: false,
      trapper: process.env.DAYTXT_WEB_TRAPPER === "1",
    })
  )["DAYTXT_PACKAGE_DIR"];

  // `wasm-release`, as `cargo x guardrails check-matrix` builds it: a debug build also links
  // Dioxus devtools, whose hot-reload socket finds no `dx serve` here and logs an error per retry.
  await run(
    $`cargo build --locked ${isolated} -p daytxt_web --bin daytxt_web --target wasm32-unknown-unknown --profile wasm-release`,
  );
  await run(
    $`cargo build --locked ${isolated} -p big_node_web --bin big_node_web --target wasm32-unknown-unknown --profile wasm-release`,
    {
      env: {
        CC_wasm32_unknown_unknown: "clang",
        CFLAGS_wasm32_unknown_unknown: "-ffreestanding",
        NIX_HARDENING_ENABLE: "",
      },
    },
  );
  const guestManifest = `${root}/src/wasm_utils_rs/Cargo.toml`;
  await run(
    $`cargo build --locked --manifest-path ${guestManifest} -p micros_nodule_guest --target wasm32-wasip3 --release`,
  );
  const guestMetadata = JSON.parse(
    await output(
      $`cargo metadata --locked --no-deps --format-version 1 --manifest-path ${guestManifest}`,
    ),
  );
  const coreNodule = `${guestMetadata.target_directory}/wasm32-wasip3/release/micros_nodule_guest.wasm`;
  await run($`cargo build --locked -p big_hive_iroh --example web_fixture`);

  // The forge service is a TypeScript nodule compiled against the pinned QuickJS runtime. When
  // the runtime is available, build the production recipe/component pair for the site; the
  // shell installs it on its node so intxt can read GitHub without `#net` itself.
  const forged = process.env.BIG_NDK_TS_RUNTIME !== undefined;
  const forge = `${root}/src/forges_nodule`;
  if (forged) {
    // Its output says nothing that matters here.
    await output($`node tools/build.ts`, { cwd: forge, quiet: true });
  } else {
    console.log(
      "BIG_NDK_TS_RUNTIME is unset: the daytxt site has no bundled forge service",
    );
  }

  // The site is the bindgen outputs, core nodule, package index, assets and boot module.
  const mother = process.env.DAYTXT_DEFAULT_MOTHER_TICKET;
  const hosting = mother ? ["--default-mother-ticket", mother] : [];
  const service = forged
    ? $`--service-manifest ${forge}/dist/forges.json --service-wasm ${forge}/dist/forges_nodule.wasm`
    : [];
  await rm(site, { recursive: true, force: true });
  await run(
    $`${assemble} ${hosting} --wasm ${built}/wasm-release/daytxt_web.wasm --node-wasm ${built}/wasm-release/big_node_web.wasm --core-nodule ${coreNodule} --packages ${packageDirectory} --cargo-lock ${root}/Cargo.lock --out ${site} ${service}`,
  );
}

if (!buildOnly && !uiOnly) {
  const relay = process.env.RELAY_URL;
  const fixture = relay
    ? JSON.stringify({ relay_url: webRelayUrl(relay) })
    : (await startFixture(`${target}/debug/examples/web_fixture`)).ready;
  const headers = {
    "content-security-policy": contentSecurityPolicy(
      relaySources(JSON.parse(fixture).relay_url),
    ),
    "referrer-policy": "no-referrer",
    "x-content-type-options": "nosniff",
  };
  const hostname = process.env.HOST ?? "127.0.0.1";
  const port = Number(process.env.PORT ?? "0");
  await serve({ hostname, port }, (url) => {
    const path = decodeURIComponent(url.pathname);
    if (path === "/fixture.json") {
      return {
        headers: { "content-type": "application/json", ...headers },
        body: fixture,
      };
    }
    // Installing the forge service adds about 10 s to every first load on a CI machine, so in an e2e
    // build only the spec that reads through it lists it (`e2e/intxt.spec.ts`).
    if (
      path === "/services/index.json" &&
      process.env.DAYTXT_WEB_TRAPPER === "1"
    ) {
      return {
        headers: { "content-type": "application/json", ...headers },
        body: "[]",
      };
    }
    if (path === "/favicon.ico") {
      return {
        status: 302,
        headers: { location: new URL("/icon-32.png", url).href },
      };
    }
    const home = path === "/" || path === "/invite-unstable";
    return siteFile(site, home ? "index.html" : path.slice(1), headers);
  });
}
