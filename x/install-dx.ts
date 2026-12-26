#!/usr/bin/env node

import { readFile } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { $, isMain, output, root, run } from "./utils.ts";

export function installationSource(cargoToml: string): string[] {
  const patchSection = cargoToml.match(
    /^\[patch\.crates-io\][ \t]*\r?\n([\s\S]*?)(?=^\[|(?![\s\S]))/m,
  )?.[1];
  if (!patchSection) {
    throw new Error("Cargo.toml is missing [patch.crates-io]");
  }
  const patch = patchSection.match(/^dioxus\s*=\s*\{([^}\n]*)\}/m)?.[1];
  if (!patch) {
    throw new Error("Cargo.toml [patch.crates-io] is missing dioxus");
  }
  const field = (name: string) =>
    patch.match(new RegExp(`\\b${name}\\s*=\\s*"([^"]+)"`))?.[1];
  const path = field("path");
  const repository = field("git");
  const revision = field("rev");
  if (path) {
    if (repository || revision) {
      throw new Error("Cargo.toml dioxus patch mixes path and Git sources");
    }
    return ["--path", path];
  }
  if (!repository || !revision) {
    throw new Error(
      "Cargo.toml dioxus patch requires path or pinned git and rev",
    );
  }
  return ["--git", repository, "--rev", revision];
}

export function resolveInstallRoot(
  root: string,
  env: Record<string, string | undefined>,
): string {
  const configuredRoot = env.DIOXUS_CLI_ROOT?.trim();
  if (configuredRoot) return resolve(root, configuredRoot);
  const targetDir = env.CARGO_TARGET_DIR?.trim();
  return resolve(root, targetDir || "target", "dioxus-cli");
}

/** Where `install` puts the CLI under an install root. */
export const dxPath = (installRoot: string) =>
  join(installRoot, "bin", process.platform === "win32" ? "dx.exe" : "dx");

export async function install(root: string, installRoot: string) {
  const source = installationSource(
    await readFile(join(root, "Cargo.toml"), "utf8"),
  );
  if (source[0] === "--path") {
    const manifest = resolve(root, source[1], "Cargo.toml");
    const metadata: { packages: { name: string; manifest_path: string }[] } =
      JSON.parse(
        await output(
          $`cargo metadata --locked --no-deps --format-version 1 --manifest-path ${manifest}`,
          { cwd: root },
        ),
      );
    const cli = metadata.packages.find((pkg) => pkg.name === "dioxus-cli");
    if (!cli) {
      throw new Error(
        `Dioxus workspace for ${manifest} has no dioxus-cli package`,
      );
    }
    source[1] = dirname(cli.manifest_path);
  }
  const executable = dxPath(installRoot);
  await run(
    $`cargo install --locked ${source} dioxus-cli --features no-downloads --root ${installRoot} --force --debug`,
    { cwd: root },
  );
  await run($`${executable} --version`);
  console.error(
    `Installed Dioxus CLI from ${source.join(" ")} at ${executable}`,
  );
}

if (isMain(import.meta)) {
  await install(root, resolveInstallRoot(root, process.env));
}
