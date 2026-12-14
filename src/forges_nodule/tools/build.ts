import { execFileSync } from "node:child_process";
import { readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { blake3 } from "@noble/hashes/blake3.js";
import { checkComponent } from "@townframe/big_ndk_ts/authoring";
import { base58btc } from "multiformats/bases/base58";
import { cartridge } from "../src/cartridge.ts";

const cwd = join(import.meta.dirname, "..");
export const production = {
  manifest: join(cwd, "dist/forges.json"),
  wasm: join(cwd, "dist/forges_nodule.wasm"),
  port: undefined,
};

/** Standalone Wasmtime uses a literal loopback origin; a node routes the sentinel itself. */
export function component(origin?: string) {
  const stem = join(
    cwd,
    "dist",
    origin ? "forges_nodule.fixture" : "forges_nodule",
  );
  execFileSync("node_modules/.bin/rolldown", ["-c", "rolldown.config.mjs"], {
    cwd,
    stdio: "inherit",
    env: { ...process.env, FORGES_GITHUB_API: origin },
  });
  execFileSync(
    process.execPath,
    ["../big_ndk_ts/componentize.mjs", `${stem}.js`, `${stem}.wasm`],
    { cwd, stdio: "inherit" },
  );
  return `${stem}.wasm`;
}

export function artifact(wasm: string) {
  const bytes = readFileSync(wasm);
  return { digest: base58btc.encode(blake3(bytes)), size: bytes.length };
}

export function build(port?: number) {
  const recipe = cartridge(port);
  const wasm = component(
    port === undefined
      ? undefined
      : `http://${recipe.permbinds.github.host}:${port}`,
  );
  checkComponent("handler", wasm, recipe.nodule);
  const manifest = join(cwd, "dist", `${recipe.name}.json`);
  writeFileSync(
    manifest,
    `${JSON.stringify({ ...recipe, handler: artifact(wasm) }, null, 2)}\n`,
  );
  return { manifest, wasm, port };
}

if (import.meta.main) console.log(build());
