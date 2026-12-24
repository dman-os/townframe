#!/usr/bin/env -S deno run --no-config --allow-read --allow-write --allow-run
// Assembles the static `daytxt_web` site from a cargo-built `daytxt_web.wasm` and a package
// directory (`<name>.manifest.json` + `<name>.component.wasm` pairs). Called by
// `x/daytxt-web.ts` (the dev loop) and by the `daytxt-web` Nix package, so the site has one
// implementation.
//
// It has no imports and shells out only to `wasm-bindgen`, `wasm-tools` and `b3sum` (all on
// PATH), so it runs inside the Nix sandbox, where `jsr:` imports cannot be fetched. Run it with
// `--no-config`.
//
//   daytxt-site.ts --wasm <cargo daytxt_web.wasm> --node-wasm <cargo big_node_web.wasm>
//                    --core-nodule <micros_nodule_guest.wasm> --packages <dir>
//                    --out <site dir> [--cargo-lock <Cargo.lock>]
//                    [--default-mother-ticket <public node ticket>]
//                    [--service-manifest <recipe.json> --service-wasm <component.wasm>]
//   daytxt-site.ts --shell-only --wasm <cargo daytxt_web.wasm> [--packages <dir>] --out <site dir>
//
// `--cargo-lock` asserts that the `wasm-bindgen` CLI matches the lock's `wasm-bindgen` crate.
// The caller owns the output directory's emptiness: `--out` must not exist or be empty.
//
// The Content-Security-Policy is an HTTP header and so belongs to whatever serves the site; see
// `x/daytxt-web.ts`.

function arg(name: string, required = true): string | undefined {
  const at = Deno.args.indexOf(name);
  const value = at < 0 ? undefined : Deno.args[at + 1];
  if (required && value === undefined) throw new Error(`missing ${name}`);
  return value;
}

async function run(command: string, args: string[]): Promise<string> {
  const output = await new Deno.Command(command, {
    args,
    stdout: "piped",
    stderr: "inherit",
  }).output();
  if (!output.success) {
    throw new Error(`${command} ${args.join(" ")} exited with ${output.code}`);
  }
  return new TextDecoder().decode(output.stdout);
}

// Strip DWARF (`--delete '^[.]debug_'`) but keep `name` and the other non-debug custom sections:
// guest panic frames use `name`, and `component-name`/`producers` are part of the component
// contract. Bare `wasm-tools strip` deletes those too. Re-stripping is byte-identical, so callers
// may pass an already-stripped input.
async function stripDebug(input: string, output: string): Promise<void> {
  await run("wasm-tools", [
    "strip",
    "--delete",
    "^[.]debug_",
    input,
    "-o",
    output,
  ]);
}

// multiformats' base58btc.encode writes this multibase prefix before the base58 digits.
function base58btc(hex: string): string {
  const alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
  const bytes = new Uint8Array(hex.length / 2);
  for (let i = 0; i < bytes.length; i++) {
    bytes[i] = parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  let leading = 0;
  while (leading < bytes.length && bytes[leading] === 0) leading++;
  const digits: number[] = [];
  for (let i = leading; i < bytes.length; i++) {
    let carry = bytes[i];
    for (let j = 0; j < digits.length; j++) {
      carry += digits[j] << 8;
      digits[j] = carry % 58;
      carry = Math.floor(carry / 58);
    }
    while (carry > 0) {
      digits.push(carry % 58);
      carry = Math.floor(carry / 58);
    }
  }
  let encoded = "1".repeat(leading);
  for (let i = digits.length - 1; i >= 0; i--) {
    encoded += alphabet[digits[i]];
  }
  return `z${encoded}`;
}

const wasmInput = arg("--wasm")!;
// Replaces the shell, its assets and any `--packages` in a site an earlier full run assembled, and
// leaves the node.
const shellOnly = Deno.args.includes("--shell-only");
const nodeWasmInput = arg("--node-wasm", !shellOnly)!;
const coreNoduleInput = arg("--core-nodule", !shellOnly)!;
const packageDirectory = arg("--packages", !shellOnly);
const site = arg("--out")!;
const cargoLock = arg("--cargo-lock", false);
const serviceManifest = arg("--service-manifest", false);
const serviceWasm = arg("--service-wasm", false);
if ((serviceManifest === undefined) !== (serviceWasm === undefined)) {
  throw new Error(
    "--service-manifest and --service-wasm must be given together",
  );
}

if (cargoLock !== undefined) {
  const lockedBindgen = (await Deno.readTextFile(cargoLock))
    .match(/\[\[package\]\]\nname = "wasm-bindgen"\nversion = "([^"]+)"/)?.[1];
  const cliBindgen = (await run("wasm-bindgen", ["--version"])).split(" ")[1]
    .trim();
  if (lockedBindgen !== cliBindgen) {
    throw new Error(
      `wasm-bindgen CLI ${cliBindgen} does not match Cargo.lock's ${lockedBindgen}; use nix develop .#ci-desktop`,
    );
  }
}

if (shellOnly && !(await Deno.stat(`${site}/big_node_web_bg.wasm`)).isFile) {
  throw new Error(`${site} has no node: build the whole site first`);
}
await Deno.mkdir(`${site}/packages`, { recursive: true });
await run("wasm-bindgen", [
  "--target",
  "web",
  "--no-typescript",
  "--out-dir",
  site,
  "--out-name",
  "daytxt_web",
  wasmInput,
]);
let guestBytes = 0;
if (!shellOnly) {
  await run("wasm-bindgen", [
    "--target",
    "web",
    "--no-typescript",
    "--out-dir",
    site,
    "--out-name",
    "big_node_web",
    nodeWasmInput,
  ]);
  await stripDebug(coreNoduleInput, `${site}/micros_nodule_guest.wasm`);
  await Deno.writeTextFile(`${site}/fixture.json`, "{}\n");
  await Deno.writeTextFile(
    `${site}/node-worker.js`,
    `import init, { boot, trace_to_console } from "./big_node_web.js";
const post = (message) => self.postMessage(JSON.stringify(message));
const params = new URL(self.location.href).searchParams;
// Queue messages from the first line so a module worker awaiting top-level init never misses
// the page's initial MessagePort transfer.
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
const relayUrlPromise = fetch("./fixture.json").then(async (response) => {
  if (!response.ok) {
    throw new Error(\`fixture.json: \${response.status}\`);
  }
  const fixture = await response.json();
  return typeof fixture.relay_url === "string" ? fixture.relay_url : undefined;
});
try {
  await init();
  trace_to_console(params.get("trace") ?? "warn");
  await new Promise((granted) =>
    navigator.locks.request("big-node-web", () => {
      granted();
      // Held for the life of the worker so two reloads on one origin never collide on OPFS.
      return new Promise(() => {});
    })
  );
  const ephemeral = params.has("ephemeral");
  const [coreComponent, relayUrl] = await Promise.all([
    coreComponentPromise,
    relayUrlPromise,
  ]);
  // The site selects a public host at build time. A link cannot redirect hosting.
  const defaultMother = ${
      JSON.stringify(arg("--default-mother-ticket", false))
    };
  const node = await boot(ephemeral, coreComponent, relayUrl, defaultMother);
  const { operatorPort, guestPort } = await next();
  node.serve_port(operatorPort);
  node.serve_guest_port(guestPort);
  post({ ready: true });
  while (true) {
    const message = await next();
    if (message && message.stop) break;
  }
  await node.stop();
  post({ done: true });
} catch (error) {
  post({ failed: String(error?.message ?? error) });
}
`,
  );
}

// One index entry per `<name>.manifest.json` beside its `<name>.component.wasm`, in name order
// (the order the desktop shell scans them in). The entry is pinned with the BLAKE3 digest of the
// component bytes, the digest big_blobs uses and `clay_mdk::package::Package::digest` computes;
// the shell verifies it before `wcmp` compiles the package. Deno's WebCrypto lacks BLAKE3, so
// `b3sum` computes it.
if (packageDirectory !== undefined) {
  const packageNames = [...Deno.readDirSync(packageDirectory)]
    .flatMap((entry) => entry.name.match(/^(.+)\.manifest\.json$/)?.[1] ?? [])
    .sort();
  {
    const index = [];
    for (const name of packageNames) {
      const source = `${packageDirectory}/${name}.component.wasm`;
      const target = `${site}/packages/${name}.component.wasm`;
      await stripDebug(source, target);
      const bytes = await Deno.readFile(target);
      guestBytes += bytes.length;
      index.push({
        location: `packages/${name}.component.wasm`,
        digest: (await run("b3sum", ["--no-names", target])).trim(),
        sidecar: JSON.parse(
          await Deno.readTextFile(`${packageDirectory}/${name}.manifest.json`),
        ),
      });
    }
    await Deno.writeTextFile(
      `${site}/packages/index.json`,
      JSON.stringify(index),
    );
  }
}

if (!shellOnly) {
  // Service cartridges the shell installs on its node at boot through the operator port. A recipe
  // names a nodule component and its permbinds; the component bytes are verified by the node's
  // registry, not by a package index, because the shell installs the pair as a service rather than
  // loading a micro.
  await Deno.mkdir(`${site}/services`, { recursive: true });
  const services = [];
  if (serviceManifest !== undefined && serviceWasm !== undefined) {
    const manifestName = serviceManifest.split("/").pop()!;
    const wasmName = serviceWasm.split("/").pop()!;
    const target = `${site}/services/${wasmName}`;
    await stripDebug(serviceWasm, target);
    const before = await Deno.readFile(serviceWasm);
    const after = await Deno.readFile(target);
    const unchanged = before.length === after.length &&
      before.every((byte, i) => byte === after[i]);
    if (unchanged) {
      await Deno.copyFile(serviceManifest, `${site}/services/${manifestName}`);
    } else {
      // The recipe pins the component digest and size; a node rejects a service whose bytes
      // disagree with the recipe it was installed from. Rewrite the pins when stripping changed
      // the component.
      const recipe = JSON.parse(await Deno.readTextFile(serviceManifest));
      if (!recipe.handler || typeof recipe.handler.digest !== "string") {
        throw new Error(
          `${serviceManifest}: stripped service bytes changed but the recipe has no handler pin`,
        );
      }
      recipe.handler.digest = base58btc(
        (await run("b3sum", ["--no-names", target])).trim(),
      );
      recipe.handler.size = after.length;
      await Deno.writeTextFile(
        `${site}/services/${manifestName}`,
        `${JSON.stringify(recipe, null, 2)}\n`,
      );
    }
    services.push({
      manifest: `services/${manifestName}`,
      wasm: `services/${wasmName}`,
    });
  }
  await Deno.writeTextFile(
    `${site}/services/index.json`,
    JSON.stringify(services),
  );
}

function matchesAt(
  buf: Uint8Array,
  offset: number,
  needle: Uint8Array,
): boolean {
  if (offset < 0 || offset + needle.length > buf.length) return false;
  for (let i = 0; i < needle.length; i++) {
    if (buf[offset + i] !== needle[i]) return false;
  }
  return true;
}

// Each `asset!` in the shell (the kit's stylesheet and fonts, the home panel's plates) is a manganis
// record in the wasm. Without `dx` its `bundled_path` stays `BundledAsset::PLACEHOLDER_HASH`, so
// `Asset::resolve()` asks for `/assets/This should be replaced by dx…` (404 + console error → e2e
// fail). Rewrite each fixed-width `__ASSETS__` CBOR blob in place, setting `bundled_path` to the
// file's own name and zero-padding the rest of the 4096-byte section so the wasm file size is
// unchanged, and copy the file to the name the shell now asks for.
//
// The record's source path is absolute on the machine that compiled the wasm (a Nix build's sandbox,
// for one), so the file is found by its path under `src/` in the tree this script is in.
const PLACEHOLDER =
  "This should be replaced by dx as part of the build process. If you see this error, make sure you are using a matching version of dx and dioxus and you are not stripping symbols from your binary.";
const MANGANIS_SECTION_SIZE = 4096;
await Deno.mkdir(`${site}/assets`, { recursive: true });
{
  const hostWasmPath = `${site}/daytxt_web_bg.wasm`;
  const wasm = await Deno.readFile(hostWasmPath);
  const ph = new TextEncoder().encode(PLACEHOLDER);
  const key = new TextEncoder().encode("bundled_path");
  const needle = new Uint8Array(key.length + 2 + ph.length);
  needle.set(key, 0);
  needle[key.length] = 0x58; // CBOR bytes, 1-byte length follows
  needle[key.length + 1] = ph.length;
  needle.set(ph, key.length + 2);
  // Map header `a3` sits right before `74 absolute_source_path`; walk back from the key.
  const srcKey = new TextEncoder().encode("absolute_source_path");
  const copied = new Map<string, string>();
  for (let at = 0; at + needle.length <= wasm.length; at++) {
    if (!matchesAt(wasm, at, needle)) continue;
    let mapStart = -1;
    for (let i = at; i >= 3; i--) {
      if (
        wasm[i] === 0xa3 && wasm[i + 1] === 0x74 &&
        matchesAt(wasm, i + 2, srcKey)
      ) {
        mapStart = i;
        break;
      }
    }
    if (mapStart < 0) {
      throw new Error(
        "daytxt_web_bg.wasm: BundledAsset map header (a3) not found",
      );
    }
    // The path is CBOR bytes (major 2) with the length in one or two bytes after the header.
    let pathAt = mapStart + 2 + srcKey.length;
    const header = wasm[pathAt++];
    if (header !== 0x58 && header !== 0x59) {
      throw new Error(
        `daytxt_web_bg.wasm: unexpected header ${header} on absolute_source_path`,
      );
    }
    let pathLength = wasm[pathAt++];
    if (header === 0x59) pathLength = pathLength << 8 | wasm[pathAt++];
    const sourcePath = new TextDecoder().decode(
      wasm.subarray(pathAt, pathAt + pathLength),
    );
    const relative = sourcePath.match(/\/(src\/[^/]+\/assets\/.+)$/)?.[1];
    if (relative === undefined) {
      throw new Error(`daytxt_web_bg.wasm: no asset path in ${sourcePath}`);
    }
    const name = relative.slice(relative.lastIndexOf("/") + 1);
    if ((copied.get(name) ?? relative) !== relative) {
      throw new Error(
        `two assets are named ${name}: ${copied.get(name)}, ${relative}`,
      );
    }
    copied.set(name, relative);
    await Deno.copyFile(
      new URL(`../${relative}`, import.meta.url),
      `${site}/assets/${name}`,
    );
    const newPathBytes = new TextEncoder().encode(name);
    if (newPathBytes.length > 23) {
      // CBOR's short form (major 2 | length) holds a length below 24.
      throw new Error(`asset name is longer than 23 bytes: ${name}`);
    }
    const newValLen = 1 + newPathBytes.length;
    const oldValLen = 2 + ph.length;
    const delta = oldValLen - newValLen;
    const regionEnd = mapStart + MANGANIS_SECTION_SIZE;
    // Shift everything after the value left by `delta`, then zero-pad the tail of the
    // fixed-width section so the wasm file length stays identical.
    const after = at + needle.length;
    wasm.copyWithin(after - delta, after, regionEnd);
    wasm[at + key.length] = 0x40 | newPathBytes.length;
    wasm.set(newPathBytes, at + key.length + 1);
    wasm.fill(0, regionEnd - delta, regionEnd);
  }
  if (!copied.has("tailwind.css")) {
    throw new Error(
      "daytxt_web_bg.wasm: the kit's stylesheet has no unpatched record (already patched, or dioxus changed the blob format)",
    );
  }
  await Deno.writeFile(hostWasmPath, wasm);
}

// Bundle-size tracking (ADR 018 §7): the host module carries `wasmtime-environ` and a second
// `wasmparser` next to the Dioxus web runtime. Print raw + gzip so regressions are visible.
if (!shellOnly) {
  const hostWasm = `${site}/daytxt_web_bg.wasm`;
  const hostBytes = (await Deno.stat(hostWasm)).size;
  const gzipped = (await new Deno.Command("gzip", {
    args: ["-c", "-9", hostWasm],
    stdout: "piped",
  }).output()).stdout.length;
  console.log(
    `bundle-size daytxt_web host=${hostBytes} gzip=${gzipped} guests=${guestBytes}`,
  );
}

// The boot module is a file, not an inline script, so a server's CSP can omit `'unsafe-inline'`
// from `script-src`: that omission is what stops a guest `javascript:` href from running.
await Deno.writeTextFile(
  `${site}/boot.js`,
  `import init from "./daytxt_web.js";
await init();
`,
);
// The same static head serves Home and invitations, without booting the node or reading a fragment.
const publicDir = new URL("../src/daytxt_web/public/", import.meta.url);
for await (const { name } of Deno.readDir(publicDir)) {
  await Deno.copyFile(new URL(name, publicDir), `${site}/${name}`);
}
