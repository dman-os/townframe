// Run: node --test x/install-dx.test.ts

import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import {
  dxPath,
  install,
  installationSource,
  resolveInstallRoot,
} from "./install-dx.ts";
import { $, output } from "./utils.ts";

test("Dioxus CLI install root prefers DIOXUS_CLI_ROOT, then CARGO_TARGET_DIR, then the repo target", () => {
  const cases: [Record<string, string>, string][] = [
    [
      {
        DIOXUS_CLI_ROOT: "/custom/dx-root",
        CARGO_TARGET_DIR: "/elsewhere/target",
      },
      "/custom/dx-root",
    ],
    [{ CARGO_TARGET_DIR: "/elsewhere/target" }, "/elsewhere/target/dioxus-cli"],
    [{}, "/workspace/repo/target/dioxus-cli"],
  ];
  for (const [env, expected] of cases) {
    assert.equal(resolveInstallRoot("/workspace/repo", env), expected);
  }
});

test("Dioxus CLI source follows the local workspace patch", () => {
  const actual = installationSource(`
[patch.crates-io]
dioxus = { path = "../fork with spaces/packages/dioxus" }
[profile.dev]
opt-level = 0
`);
  assert.deepEqual(actual, ["--path", "../fork with spaces/packages/dioxus"]);
});

test("Dioxus CLI source preserves a pinned Git patch", () => {
  const repository = "https://github.com/dioxuslabs/dioxus";
  const actual = installationSource(`
[patch.crates-io]
dioxus = { git = "${repository}", rev = "pinned-revision" }
`);
  assert.deepEqual(actual, ["--git", repository, "--rev", "pinned-revision"]);
});

test("Dioxus CLI source rejects absent, ambiguous and unpinned patches", () => {
  for (const cargoToml of [
    "[workspace]\n",
    '[patch.crates-io]\nother = { path = "../other" }\n',
    '# [patch.crates-io]\ndioxus = { path = "../other" }\n',
    '[patch.crates-io]\n[profile.dev]\ndioxus = { path = "../other" }\n',
    '[patch.crates-io]\ndioxus = { git = "repository" }\n',
    '[patch.crates-io]\ndioxus = { path = "local", git = "repository", rev = "pin" }\n',
  ]) {
    assert.throws(() => installationSource(cargoToml), Error, cargoToml);
  }
});

test("Dioxus CLI installs the metadata-selected local package with spaced paths", async () => {
  const directory = await mkdtemp(join(tmpdir(), "dx-install-"));
  const priorTargetDir = process.env.CARGO_TARGET_DIR;
  const files = {
    "app/Cargo.toml":
      '[patch.crates-io]\ndioxus = { path = "../fork with spaces/library" }\n',
    "fork with spaces/Cargo.toml":
      '[workspace]\nmembers = ["library", "tools/cli"]\nresolver = "3"\n',
    "fork with spaces/library/Cargo.toml":
      '[package]\nname = "dioxus"\nversion = "0.0.0"\nedition = "2024"\n[lib]\npath = "lib.rs"\n',
    "fork with spaces/library/lib.rs": "",
    "fork with spaces/tools/cli/Cargo.toml":
      '[package]\nname = "dioxus-cli"\nversion = "0.0.0"\nedition = "2024"\n[[bin]]\nname = "dx"\npath = "main.rs"\n[features]\nno-downloads = []\n',
    "fork with spaces/tools/cli/main.rs":
      '#[cfg(not(feature = "no-downloads"))]\ncompile_error!("no-downloads feature is required");\nfn main() { println!("fixture dx"); }\n',
    "fork with spaces/Cargo.lock":
      'version = 4\n[[package]]\nname = "dioxus"\nversion = "0.0.0"\n[[package]]\nname = "dioxus-cli"\nversion = "0.0.0"\n',
  };
  try {
    for (const [name, text] of Object.entries(files)) {
      await mkdir(join(directory, name, ".."), { recursive: true });
      await writeFile(join(directory, name), text);
    }
    delete process.env.CARGO_TARGET_DIR;
    const destination = join(directory, "dx root");
    await install(join(directory, "app"), destination);
    assert.equal(
      await output($`${dxPath(destination)} --version`),
      "fixture dx",
    );
    assert.ok(!existsSync(join(directory, "app/target")));
  } finally {
    if (priorTargetDir !== undefined) {
      process.env.CARGO_TARGET_DIR = priorTargetDir;
    }
    await rm(directory, { recursive: true });
  }
});
