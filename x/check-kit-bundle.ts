#!/usr/bin/env node

/**
 * Fails when the kit's generated stylesheets are stale: the token CSS
 * (`styles/tokens.generated.css`, from `styles/tokens/*.tokens.json`) or the Tailwind bundle
 * (`assets/tailwind.css`, from `tailwind.css`, every skin under `styles/kit/` and every class the
 * repository's sources name). The bundle is what the shell links, so a skin or token edited
 * without regenerating it ships the old look.
 *
 * It regenerates both into temporary files and compares, which costs about a second. With
 * `--write` it updates the committed files instead of failing.
 */

import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { root } from "./utils.ts";

const kit = join(root, "src/clay_dioxus_kit");
const bundle = join(kit, "assets/tailwind.css");
const write = process.argv.includes("--write");

/** Runs a command, whose stderr matters only when it fails. */
function run(command: string, args: string[]) {
  const { status, stderr, error } = spawnSync(command, args, {
    cwd: root,
    stdio: ["ignore", "inherit", "pipe"],
    encoding: "utf8",
  });
  if (error) throw error;
  if (status !== 0) {
    console.error(stderr);
    throw new Error(`${command} ${args.join(" ")} exited with ${status}`);
  }
}

// The Tailwind bundle imports the generated tokens, so they are brought up to date first.
run(process.execPath, ["x/design-tokens.ts", write ? "--write" : "--check"]);

const scratch = mkdtempSync(join(tmpdir(), "kit-bundle-"));
let fresh: string;
try {
  const output = write ? bundle : join(scratch, "tailwind.css");
  run("tailwindcss", ["-i", join(kit, "tailwind.css"), "-o", output]);
  fresh = readFileSync(output, "utf8");
} finally {
  rmSync(scratch, { recursive: true });
}
if (write) {
  console.log("regenerated the kit's token CSS and Tailwind bundle");
  process.exit();
}

const committed = readFileSync(bundle, "utf8");
if (committed !== fresh) {
  const lines = fresh.split("\n");
  const line =
    committed.split("\n").findIndex((text, index) => text !== lines[index]) + 1;
  console.error(
    `assets/tailwind.css is stale (first difference at line ${line}). ` +
      "Regenerate it: node x/check-kit-bundle.ts --write",
  );
  process.exit(1);
}
console.log("the kit's token CSS and Tailwind bundle are current");
