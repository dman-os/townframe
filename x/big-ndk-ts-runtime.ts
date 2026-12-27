#!/usr/bin/env node

// Print the path of the QuickJS runtime that `src/big_ndk_ts` compiles TypeScript nodules against,
// building it from source the first time (src/big_ndk_ts/runtime/README.md). The path is the only
// line on stdout; everything else goes to stderr. Run it in the dev shell (`nix develop`):
//
//   export BIG_NDK_TS_RUNTIME=$(node x/big-ndk-ts-runtime.ts)
//
// When `BIG_NDK_TS_RUNTIME` is already set, that file is checked and its path printed. Otherwise the
// runtime is kept in `.releases/big-ndk-ts/<sha256>.wasm`. The SHA-256 is
// pinned, and any file that does not match it is an error.
//
// A build downloads the 195 MB WASI SDK and needs about 2 GB of disk, all of it removed afterwards.

import { spawn } from "node:child_process";
import { once } from "node:events";
import { existsSync } from "node:fs";
import {
  copyFile,
  mkdir,
  mkdtemp,
  open,
  readFile,
  realpath,
  rename,
  rm,
  symlink,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { $, isMain, output, root, run } from "./utils.ts";

const upstream = "https://github.com/andreiltd/componentize-qjs";
const wasiSdk = {
  url: "https://github.com/WebAssembly/wasi-sdk/releases/download/wasi-sdk-35/wasi-sdk-35.0-x86_64-linux.tar.gz",
  sha256: "92848e3c1e3ba924d88489232ab916af7e7ff143ae9dd5f0e437ee0ba4e88d72",
};

// The shared libraries the SDK's prebuilt clang and libclang may want from the system, and the
// nixpkgs package that has each. NixOS has no system library directory for them to be found in.
const nixPackages: Record<string, string> = {
  "libtinfo.so.6": "ncurses.out",
  "libz.so.1": "zlib.out",
  "libstdc++.so.6": "stdenv.cc.cc.lib",
  "libgcc_s.so.1": "stdenv.cc.cc.lib",
};

const recipe = `${root}/src/big_ndk_ts/runtime`;

/** Says how far this is on stderr: stdout is for the path. */
const log = (...words: string[]) => console.error(...words);
const onPath = (program: string) =>
  (process.env.PATH ?? "")
    .split(":")
    .some((directory) => existsSync(join(directory, program)));

/** The absolute path of a runtime whose SHA-256 is the pinned one, built if there is none yet. */
export async function bigNdkTsRuntime(): Promise<string> {
  const pinned = (
    await readFile(`${recipe}/componentize-qjs-runtime.sha256`, "utf8")
  ).split(/\s/)[0];

  const given = process.env.BIG_NDK_TS_RUNTIME;
  if (given) {
    const runtime = resolve(given);
    await verify(runtime, pinned);
    return runtime;
  }

  // Cargo metadata alone doesn't provision mbx's target symlink in a fresh checkout.
  const cache = `${root}/.releases/big-ndk-ts`;
  await mkdir(cache, { recursive: true });
  const runtime = `${cache}/${pinned}.wasm`;

  // One build at a time: a second caller waits here and then finds the first one's result. Node has
  // no file locks, so a `flock` child holds it until its stdin closes, which happens when this
  // process ends, however it ends.
  const lock = spawn("flock", [`${cache}/lock`, "sh", "-c", "echo; exec cat"], {
    stdio: ["pipe", "pipe", "inherit"],
  });
  await once(lock.stdout, "data");
  try {
    if (!existsSync(runtime)) await publish(runtime, pinned);
  } finally {
    lock.stdin.end();
  }
  await verify(runtime, pinned);
  return runtime;
}

/** Builds the runtime and puts it at `runtime` in one step. */
async function publish(runtime: string, pinned: string) {
  // A checkout beneath this repo inherits .cargo/config.toml. The guest linker's
  // --allow-multiple-definition is not a valid argument to the SDK's clang.
  const work = await mkdtemp(join(tmpdir(), "daytxt-qjs-"));
  try {
    const built = await build(work);
    await verify(built, pinned);
    // The temporary build can be on a different filesystem. Publish by renaming within the cache.
    const partial = `${runtime}.partial`;
    await copyFile(built, partial);
    await rename(partial, runtime);
  } finally {
    await discard(work);
  }
}

async function build(work: string): Promise<string> {
  if (process.platform !== "linux" || process.arch !== "x64") {
    throw new Error(
      `the runtime's pinned WASI SDK is for x86_64 Linux, not ${process.arch} ${process.platform}: ` +
        "build it there and set BIG_NDK_TS_RUNTIME to a copy",
    );
  }

  const script = `${recipe}/build.sh`;
  // `build.sh` refuses any other commit, so it holds the pin.
  const commit = (await readFile(script, "utf8")).match(
    /^pinned=([0-9a-f]{40})$/m,
  )?.[1];
  if (!commit) throw new Error(`${script} names no pinned commit`);

  const sdk = await timed("WASI SDK", () => fetchSdk(work));
  const checkout = join(work, "componentize-qjs");
  await timed("componentize-qjs checkout", async () => {
    await run($`git init --quiet ${checkout}`);
    await run($`git fetch --quiet --depth 1 ${upstream} ${commit}`, {
      cwd: checkout,
    });
    await run($`git -c advice.detachedHead=false checkout --quiet FETCH_HEAD`, {
      cwd: checkout,
    });
  });

  const out = join(work, "componentize_qjs_runtime.wasm");
  const libraries = await loaderPath(sdk, join(work, "lib"));
  await timed("runtime build", async () => {
    await run($`bash ${script} ${checkout} ${out}`, {
      env: { WASI_SDK: sdk, LD_LIBRARY_PATH: libraries },
      toStderr: true,
    });
  });
  return out;
}

/** Downloads the WASI SDK and unpacks it only once its archive has the pinned SHA-256. */
async function fetchSdk(work: string): Promise<string> {
  const archive = join(work, "wasi-sdk.tar.gz");
  log("Downloading", wasiSdk.url);
  await download(wasiSdk.url, archive);
  await verify(archive, wasiSdk.sha256);

  const sdk = join(work, "wasi-sdk");
  await mkdir(sdk);
  await run($`tar -xzf ${archive} -C ${sdk} --strip-components=1`);
  await rm(archive);
  return sdk;
}

/**
 * Downloads a file in parallel ranges, each on its own connection, since `fetch` here is HTTP/1.1.
 * GitHub's release host can hold a connection to 20 KB/s, which makes the SDK a three-hour download,
 * while each further connection gets as much again.
 */
async function download(url: string, to: string): Promise<void> {
  const head = await fetch(url, { method: "HEAD" });
  const size = Number(head.headers.get("content-length"));
  if (!head.ok || !size) throw new Error(`${url} answered ${head.status}`);
  const connections = 32;
  const length = Math.ceil(size / connections);
  await using file = await open(to, "w");
  await Promise.all(
    Array.from({ length: connections }, async (_, index) => {
      let at = index * length;
      const end = Math.min(at + length, size) - 1;
      const response = await fetch(url, {
        headers: { range: `bytes=${at}-${end}` },
      });
      if (response.status !== 206 || !response.body) {
        throw new Error(`${url} answered ${response.status} to a range`);
      }
      for await (const chunk of response.body) {
        await file.write(chunk, 0, chunk.length, at);
        at += chunk.length;
      }
    }),
  );
}

/**
 * The `LD_LIBRARY_PATH` under which the SDK's clang and libclang load. Where the system already has
 * what they need it is the current one. Otherwise `links` is added to it, holding only the missing
 * libraries: whole package directories would also change what the other tools of the build load.
 */
async function loaderPath(
  sdk: string,
  links: string,
): Promise<string | undefined> {
  const current = process.env.LD_LIBRARY_PATH;
  const binaries = [`${sdk}/bin/clang`, `${sdk}/lib/libclang.so`];
  const missing = await missingLibraries(binaries, current);
  if (missing.length === 0) return current;

  log("Missing for the WASI SDK:", missing.join(", "));
  const install = "install them, or run this where `nix` is available";
  if (!onPath("nix")) {
    throw new Error(`the WASI SDK needs ${missing.join(", ")}: ${install}`);
  }
  await mkdir(links);
  for (const library of missing) {
    const name = nixPackages[library];
    if (!name) throw new Error(`the WASI SDK needs ${library}: ${install}`);
    // The nixpkgs this repository's flake.lock pins, so its glibc is the dev shell's.
    const store = await output(
      $`nix --extra-experimental-features ${"nix-command flakes"} build --inputs-from ${root} --no-link --print-out-paths nixpkgs#${name}`,
    );
    await symlink(join(store, "lib", library), join(links, library));
  }

  const extended = current ? `${current}:${links}` : links;
  const still = await missingLibraries(binaries, extended);
  if (still.length > 0) {
    throw new Error(`the WASI SDK still lacks ${still.join(", ")}`);
  }
  return extended;
}

async function missingLibraries(
  binaries: string[],
  libraryPath: string | undefined,
): Promise<string[]> {
  const listing = await output($`ldd ${binaries}`, {
    env: { LD_LIBRARY_PATH: libraryPath },
  });
  return [
    ...new Set(
      [...listing.matchAll(/^\s*(\S+) => not found/gm)].map(
        (match) => match[1],
      ),
    ),
  ];
}

/** Removes a build's directory, and the target directory mbx keeps for its checkout elsewhere. */
async function discard(work: string): Promise<void> {
  if (onPath("mbx")) {
    await run($`mbx clean --under ${await realpath(work)}`, { toStderr: true });
  }
  await rm(work, { recursive: true, force: true });
}

async function verify(file: string, expected: string): Promise<void> {
  const actual = (await output($`sha256sum ${file}`)).split(/\s/)[0];
  if (actual !== expected) {
    throw new Error(`${file} has SHA-256 ${actual}, expected ${expected}`);
  }
}

async function timed<T>(name: string, step: () => Promise<T>): Promise<T> {
  const start = performance.now();
  const result = await step();
  log(
    "Finished",
    `${name} in ${((performance.now() - start) / 1000).toFixed(1)} s`,
  );
  return result;
}

if (isMain(import.meta)) console.log(await bigNdkTsRuntime());
