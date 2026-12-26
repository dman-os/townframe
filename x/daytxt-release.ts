#!/usr/bin/env node

// Builds, packs and checks a release of the daytxt web app. The result is one directory that
// `x/daytxt-deploy.ts` puts in an image; nothing here touches a server.
//
//   nix develop -c node x/daytxt-release.ts build      build the site from a clean commit, then pack it
//   nix develop -c node x/daytxt-release.ts pack       pack the site an earlier build left
//   nix develop .#deploy -c node x/daytxt-release.ts serve [release]
//                                                      serve one as the container will, on HOST:PORT
//   node x/daytxt-release.ts list                      the releases on this machine
//
// `--allow-dirty` builds from a tree with uncommitted changes. The release says so in its name, and
// deploying one takes the same flag.
//
// A release is `.releases/daytxt-web/<date>-<commit>/`: the site with every compressible file
// also in Brotli and a content hash beside each, the server's configuration, and `release.json`,
// which says what it was built from and what is in it. There is no gzip: every browser that can run
// the app takes Brotli over HTTPS.

import { type ChildProcess, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import {
  copyFile,
  mkdir,
  readdir,
  readFile,
  rename,
  stat,
  writeFile,
} from "node:fs/promises";
import { basename, dirname, join, relative } from "node:path";
import { promisify } from "node:util";
import { brotliCompress, constants } from "node:zlib";
import { bigNdkTsRuntime } from "./big-ndk-ts-runtime.ts";
import { contentSecurityPolicy } from "./daytxt-csp.ts";
import { $, exited, isMain, output, root, run } from "./utils.ts";

/** What a release holds, and what a returning browser will be asked to upgrade to. */
export type Release = {
  version: string;
  commit: string;
  dirty: boolean;
  built: string;
  packages: Component[];
  services: Component[];
  /** SHA-256 of every file a browser can ask for, by path. */
  files: Record<string, string>;
};

/** A component a browser keeps installed. It fetches new bytes only when `version` changes. */
export type Component = {
  name: string;
  version: string;
  digest: string;
  /**
   * Changes when what the component does can have changed. A micro's digest is enough for that. A
   * service is JavaScript in an engine snapshot, whose bytes differ from one build to the next, so
   * for a service it is a hash of the bundle, the engine and the recipe.
   */
  source: string;
};

/** The micros a release carries. A build for the browser tests also has test guests. */
const PACKAGES = [
  "dayframe.counter",
  "dayframe.intxt",
  "dayframe.lab",
  "dayframe.layout",
  "dayframe.slides",
  "dayframe.theme-lab",
];
const SERVICES = ["forges"];

const COMPRESSED = /\.(css|html|js|json|wasm)$/;

/** Not in the target directory, which mbx prunes and a machine that only deploys does not have. */
const RELEASES = `${root}/.releases/daytxt-web`;

const read = (path: string) => readFile(path, "utf8");
const writeJson = (path: string, value: unknown) =>
  writeFile(path, `${JSON.stringify(value, undefined, 2)}\n`);

async function targetDirectory() {
  const metadata = JSON.parse(
    await output($`cargo metadata --locked --no-deps --format-version 1`, {
      quiet: true,
    }),
  );
  return `${metadata.target_directory}/daytxt_web`;
}

/** The directories of the releases on this machine, oldest first. */
export async function releases(): Promise<string[]> {
  if (!existsSync(RELEASES)) return [];
  return (await readdir(RELEASES))
    .filter((name) => existsSync(`${RELEASES}/${name}/release.json`))
    .sort()
    .map((name) => `${RELEASES}/${name}`);
}

/** Every file under a directory. */
export async function filesUnder(directory: string): Promise<string[]> {
  const entries = await readdir(directory, {
    recursive: true,
    withFileTypes: true,
  });
  return entries
    .filter((entry) => !entry.isDirectory())
    .map((entry) => join(entry.parentPath, entry.name));
}

/** The release named by `version`, or the newest. */
export async function findRelease(version?: string) {
  const all = await releases();
  const found =
    version === undefined
      ? all.at(-1)
      : all.find((path) => basename(path) === version);
  if (found === undefined) {
    throw new Error(
      version === undefined
        ? "there is no release on this machine: run x/daytxt-release.ts build"
        : `there is no release ${version} on this machine`,
    );
  }
  const release: Release = JSON.parse(await read(`${found}/release.json`));
  return { directory: found, release };
}

export const sha256 = (bytes: Uint8Array | string) =>
  createHash("sha256").update(bytes).digest("hex");

async function commitOf(allowDirty: boolean) {
  const commit = await output($`git rev-parse HEAD`);
  const changed = (
    await output($`git status --porcelain --untracked-files=no`)
  ).trim();
  if (changed !== "" && !allowDirty) {
    throw new Error(
      `the tree has uncommitted changes, so a release could not be traced to a commit:\n${changed}\nCommit them, or pass --allow-dirty.`,
    );
  }
  return { commit, dirty: changed !== "" };
}

async function build() {
  // A leftover from a browser-test shell would put the test guests in the site.
  await run($`${process.execPath} x/daytxt-web.ts --build`, {
    env: {
      BIG_NDK_TS_RUNTIME: await bigNdkTsRuntime(),
      DAYTXT_WEB_TRAPPER: undefined,
    },
  });
}

async function serviceSource({
  handler,
  ...recipe
}: {
  name: string;
  handler: { digest: string };
}) {
  const built = `${root}/src/${recipe.name}_nodule/dist`;
  const last = JSON.parse(await read(`${built}/${recipe.name}.json`));
  if (last.handler.digest !== handler.digest) {
    throw new Error(
      `the site's ${recipe.name} is not the one last built in ${built}: build the site again`,
    );
  }
  const parts = [
    await read(`${built}/${recipe.name}_nodule.js`),
    await read(
      `${root}/src/big_ndk_ts/runtime/componentize-qjs-runtime.sha256`,
    ),
    JSON.stringify(recipe),
  ];
  return sha256(parts.join("\0"));
}

/** Refuses a site that boots here and fails for a reader: a missing service, a test guest. */
async function contents(site: string) {
  const index: {
    digest: string;
    sidecar: { id: string; package_version: number };
  }[] = JSON.parse(await read(`${site}/packages/index.json`));
  const packages = index.map(({ digest, sidecar }) => ({
    name: sidecar.id,
    version: String(sidecar.package_version),
    digest,
    source: digest,
  }));
  const services: Component[] = [];
  const installed: { manifest: string; wasm: string }[] = JSON.parse(
    await read(`${site}/services/index.json`),
  );
  for (const { manifest, wasm } of installed) {
    const recipe: {
      name: string;
      version: string;
      handler: { digest: string; size: number };
    } = JSON.parse(await read(`${site}/${manifest}`));
    const { size } = await stat(`${site}/${wasm}`);
    if (recipe.handler.size !== size) {
      throw new Error(
        `${wasm} is ${size} bytes and its recipe says ${recipe.handler.size}`,
      );
    }
    services.push({
      name: recipe.name,
      version: recipe.version,
      digest: recipe.handler.digest,
      source: await serviceSource(recipe),
    });
  }
  const same = (found: Component[], expected: string[]) =>
    JSON.stringify(found.map(({ name }) => name).sort()) ===
    JSON.stringify([...expected].sort());
  if (!same(packages, PACKAGES) || !same(services, SERVICES)) {
    throw new Error(
      `the site has the micros ${packages
        .map(({ name }) => name)
        .join(", ")} and the services ${
        services.map(({ name }) => name).join(", ") || "none"
      }; a release has exactly ${PACKAGES.join(", ")} and ${SERVICES.join(
        ", ",
      )}`,
    );
  }
  return { packages, services };
}

async function pack(allowDirty: boolean) {
  const { commit, dirty } = await commitOf(allowDirty);
  const site = `${await targetDirectory()}/site`;
  const { packages, services } = await contents(site);

  const built = new Date().toISOString();
  const stamp = built
    .replace(/\.\d+Z$/, "")
    .replaceAll(/[-:]/g, "")
    .replace("T", "-");
  const version = `${stamp}-${commit.slice(0, 12)}${dirty ? "-dirty" : ""}`;
  // Named only once it is whole, so a pack that stopped half way is never taken for a release.
  const partial = `${RELEASES}/.${version}`;
  const files: Record<string, string> = {};
  const totals = { plain: 0, brotli: 0 };

  await Promise.all(
    (await filesUnder(site)).map(async (path) => {
      const name = relative(site, path);
      // The server answers this one, from the relay it was given.
      if (name === "fixture.json") return;
      const bytes = await readFile(path);
      const packed = `${partial}/site/${name}`;
      await mkdir(dirname(packed), { recursive: true });
      const hash = sha256(bytes);
      files[name] = hash;
      totals.plain += bytes.length;
      // Quoted, because it is the header's value as it is sent. Each encoding has its own: a
      // cache may hold both, and they are different bytes.
      const write = async (suffix: string, data: Uint8Array) => {
        await writeFile(`${packed}${suffix}`, data);
        await writeFile(
          `${packed}${suffix}.etag`,
          `"${hash.slice(0, 32)}${suffix.replace(".", "-")}"`,
        );
      };
      await write("", bytes);
      if (!COMPRESSED.test(name)) return;
      const brotli = await promisify(brotliCompress)(bytes, {
        params: {
          // Avoid the exhaustive search on the large Wasm modules.
          [constants.BROTLI_PARAM_QUALITY]: name.endsWith(".wasm") ? 9 : 11,
          [constants.BROTLI_PARAM_LGWIN]: 24,
          [constants.BROTLI_PARAM_SIZE_HINT]: bytes.length,
        },
      });
      totals.brotli += brotli.length;
      await write(".br", brotli);
    }),
  );

  const release: Release = {
    version,
    commit,
    dirty,
    built,
    packages,
    services,
    files: Object.fromEntries(Object.entries(files).sort()),
  };
  await writeJson(`${partial}/release.json`, release);
  // The site carries what it is, so a deployed release can be compared with the next one. It lists
  // only what a browser is served anyway.
  await writeJson(`${partial}/site/release.json`, release);
  await copyFile(`${root}/tools/daytxt-web/Caddyfile`, `${partial}/Caddyfile`);
  await writeFile(
    `${partial}/csp.caddy`,
    `header Content-Security-Policy "${contentSecurityPolicy(
      "{relay_sources}",
    )}"\n`,
  );
  const directory = `${RELEASES}/${version}`;
  await rename(partial, directory);

  const mib = (bytes: number) => `${(bytes / 1024 / 1024).toFixed(1)} MiB`;
  console.log(
    `${version}: ${Object.keys(files).length} files, ${mib(totals.plain)}, ${mib(
      totals.brotli,
    )} in Brotli\n${directory}`,
  );
}

/** Starts `caddy` on a release's own configuration. Ends when the server does. */
export function serveRelease(
  [command, ...before]: string[],
  {
    configuration,
    root,
    address,
    relayHost,
  }: {
    configuration: string;
    root: string;
    address: string;
    relayHost: string;
  },
): ChildProcess {
  const args = $`${before} run --adapter caddyfile --config ${configuration}`;
  return spawn(command, args, {
    // As in the container, which has nothing of this machine's environment.
    env: {
      PATH: process.env.PATH,
      HOME: "/",
      DAYTXT_ROOT: root,
      DAYTXT_LISTEN: address,
      DAYTXT_RELAY_HOST: relayHost,
    },
    stdio: ["ignore", "inherit", "inherit"],
  });
}

if (isMain(import.meta)) {
  const args = process.argv.slice(2);
  const [command, release] = args.filter((arg) => !arg.startsWith("--"));
  const allowDirty = args.includes("--allow-dirty");
  switch (command) {
    case "build":
      await commitOf(allowDirty);
      await build();
      await pack(allowDirty);
      break;
    case "pack":
      await pack(allowDirty);
      break;
    case "serve": {
      const { directory } = await findRelease(release);
      const relayHost = process.env.DAYTXT_RELAY_HOST ?? "";
      if (/\.(:|$)/.test(relayHost)) {
        throw new Error(
          "DAYTXT_RELAY_HOST ends in a dot: Firefox would block the relay",
        );
      }
      const address = `${process.env.HOST ?? "127.0.0.1"}:${process.env.PORT ?? "4519"}`;
      console.log(`${basename(directory)} on http://${address}`);
      const server = serveRelease(["caddy"], {
        configuration: `${directory}/Caddyfile`,
        root: `${directory}/site`,
        address,
        relayHost,
      });
      process.exitCode = await exited(server);
      break;
    }
    case "list":
      for (const path of await releases()) console.log(basename(path));
      break;
    default:
      console.error(
        "usage: daytxt-release.ts build | pack | serve [release] | list [--allow-dirty]",
      );
      process.exit(2);
  }
}
