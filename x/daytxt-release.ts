#!/usr/bin/env -S deno run --allow-all

// Builds, packs and checks a release of the daytxt web app. The result is one directory that
// `x/daytxt-deploy.ts` puts in an image; nothing here touches a server.
//
//   nix develop -c deno run -A x/daytxt-release.ts build      build the site from a clean commit, then pack it
//   nix develop -c deno run -A x/daytxt-release.ts pack       pack the site an earlier build left
//   nix develop .#deploy -c deno run -A x/daytxt-release.ts serve [release]
//                                                             serve one as the container will, on HOST:PORT
//   deno run -A x/daytxt-release.ts list                      the releases on this machine
//
// `--allow-dirty` builds from a tree with uncommitted changes. The release says so in its name, and
// deploying one takes the same flag.
//
// A release is `.releases/daytxt-web/<date>-<commit>/`: the site with every compressible file
// also in Brotli and a content hash beside each, the server's configuration, and `release.json`,
// which says what it was built from and what is in it. There is no gzip: every browser that can run
// the app takes Brotli over HTTPS.

import { walk } from "jsr:@std/fs@1.0.23/walk";
import { promisify } from "node:util";
import { brotliCompress, constants } from "node:zlib";
import { bigNdkTsRuntime } from "./big-ndk-ts-runtime.ts";
import { contentSecurityPolicy } from "./daytxt-csp.ts";
import { $ } from "./utils.ts";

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
const RELEASES = $.relativeDir("../.releases/daytxt-web");

async function targetDirectory() {
  const metadata = await $`cargo metadata --locked --no-deps --format-version 1`
    .printCommand(false)
    .json<{ target_directory: string }>();
  return $.path(metadata.target_directory).join("daytxt_web");
}

/** The releases on this machine, oldest first. */
export async function releases() {
  if (!(await RELEASES.exists())) return [];
  const names = [];
  for await (const entry of RELEASES.readDir()) {
    if (await entry.path.join("release.json").exists()) names.push(entry.path);
  }
  return names.sort((a, b) => (a.basename() < b.basename() ? -1 : 1));
}

/** The release named by `version`, or the newest. */
export async function findRelease(version?: string) {
  const all = await releases();
  const found =
    version === undefined
      ? all.at(-1)
      : all.find((path) => path.basename() === version);
  if (found === undefined) {
    throw new Error(
      version === undefined
        ? "there is no release on this machine: run x/daytxt-release.ts build"
        : `there is no release ${version} on this machine`,
    );
  }
  const release = await found.join("release.json").readJson<Release>();
  return { directory: found, release };
}

export async function sha256(bytes: Uint8Array<ArrayBuffer>) {
  const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
  return [...digest].map((byte) => byte.toString(16).padStart(2, "0")).join("");
}

async function commitOf(allowDirty: boolean) {
  const commit = (await $`git rev-parse HEAD`.text()).trim();
  const changed = (
    await $`git status --porcelain --untracked-files=no`.text()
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
  await $`deno run --allow-all x/daytxt-web.ts --build`.env({
    BIG_NDK_TS_RUNTIME: await bigNdkTsRuntime(),
    DAYTXT_WEB_TRAPPER: undefined,
  });
}

async function serviceSource({
  handler,
  ...recipe
}: {
  name: string;
  handler: { digest: string };
}) {
  const root = $.relativeDir("../src");
  const built = root.join(`${recipe.name}_nodule/dist`);
  const last = await built
    .join(`${recipe.name}.json`)
    .readJson<{ handler: { digest: string } }>();
  if (last.handler.digest !== handler.digest) {
    throw new Error(
      `the site's ${recipe.name} is not the one last built in ${built}: build the site again`,
    );
  }
  const parts = [
    await built.join(`${recipe.name}_nodule.js`).readText(),
    await root
      .join("big_ndk_ts/runtime/componentize-qjs-runtime.sha256")
      .readText(),
    JSON.stringify(recipe),
  ];
  return await sha256(new TextEncoder().encode(parts.join("\0")));
}

/** Refuses a site that boots here and fails for a reader: a missing service, a test guest. */
async function contents(site: ReturnType<typeof $.path>) {
  const index = await site.join("packages/index.json").readJson<
    {
      location: string;
      digest: string;
      sidecar: { id: string; package_version: number };
    }[]
  >();
  const packages = index.map(({ digest, sidecar }) => ({
    name: sidecar.id,
    version: String(sidecar.package_version),
    digest,
    source: digest,
  }));
  const services = [];
  for (const { manifest, wasm } of await site
    .join("services/index.json")
    .readJson<{ manifest: string; wasm: string }[]>()) {
    const recipe = await site.join(manifest).readJson<{
      name: string;
      version: string;
      handler: { digest: string; size: number };
    }>();
    const size = (await Deno.stat(site.join(wasm).toString())).size;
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
  const site = (await targetDirectory()).join("site");
  const { packages, services } = await contents(site);

  const built = new Date().toISOString();
  const stamp = built
    .replace(/\.\d+Z$/, "")
    .replaceAll(/[-:]/g, "")
    .replace("T", "-");
  const version = `${stamp}-${commit.slice(0, 12)}${dirty ? "-dirty" : ""}`;
  // Named only once it is whole, so a pack that stopped half way is never taken for a release.
  const partial = RELEASES.join(`.${version}`);
  const files: Record<string, string> = {};
  const totals = { plain: 0, brotli: 0 };

  await Promise.all(
    (await Array.fromAsync(walk(site.toString(), { includeDirs: false }))).map(
      async ({ path }) => {
        const name = site.relative(path);
        // The server answers this one, from the relay it was given.
        if (name === "fixture.json") return;
        const bytes = await Deno.readFile(path);
        const output = partial.join("site", name);
        await output.parentOrThrow().ensureDir();
        const hash = await sha256(bytes);
        files[name] = hash;
        totals.plain += bytes.length;
        // Quoted, because it is the header's value as it is sent. Each encoding has its own: a
        // cache may hold both, and they are different bytes.
        const write = async (suffix: string, data: Uint8Array) => {
          await Deno.writeFile(`${output}${suffix}`, data);
          await Deno.writeTextFile(
            `${output}${suffix}.etag`,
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
      },
    ),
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
  await partial.join("release.json").writeJsonPretty(release);
  // The site carries what it is, so a deployed release can be compared with the next one. It lists
  // only what a browser is served anyway.
  await partial.join("site/release.json").writeJsonPretty(release);
  await $.path(import.meta.resolve("../tools/daytxt-web/Caddyfile")).copyFile(
    partial.join("Caddyfile"),
  );
  await partial
    .join("csp.caddy")
    .writeText(
      `header Content-Security-Policy "${contentSecurityPolicy(
        "{relay_sources}",
      )}"\n`,
    );
  const directory = RELEASES.join(version);
  await partial.rename(directory);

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
) {
  return new Deno.Command(command, {
    args: [
      ...before,
      "run",
      "--adapter",
      "caddyfile",
      "--config",
      configuration,
    ],
    // As in the container, which has nothing of this machine's environment.
    clearEnv: true,
    env: {
      PATH: Deno.env.get("PATH")!,
      HOME: "/",
      DAYTXT_ROOT: root,
      DAYTXT_LISTEN: address,
      DAYTXT_RELAY_HOST: relayHost,
    },
    stdin: "null",
  }).spawn();
}

if (import.meta.main) {
  const [command, ...rest] = Deno.args.filter((arg) => !arg.startsWith("--"));
  const allowDirty = Deno.args.includes("--allow-dirty");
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
      const { directory } = await findRelease(rest[0]);
      const address = `${Deno.env.get("HOST") ?? "127.0.0.1"}:${
        Deno.env.get("PORT") ?? "4519"
      }`;
      console.log(`${directory.basename()} on http://${address}`);
      const status = await serveRelease(["caddy"], {
        configuration: directory.join("Caddyfile").toString(),
        root: directory.join("site").toString(),
        address,
        relayHost: Deno.env.get("DAYTXT_RELAY_HOST") ?? "",
      }).status;
      Deno.exit(status.code);
      break;
    }
    case "list":
      for (const path of await releases()) console.log(path.basename());
      break;
    default:
      console.error(
        "usage: daytxt-release.ts build | pack | serve [release] | list [--allow-dirty]",
      );
      Deno.exit(2);
  }
}
