#!/usr/bin/env -S deno run --allow-all

// Print the path of the QuickJS runtime that `src/big_ndk_ts` compiles TypeScript nodules against,
// building it from source the first time (src/big_ndk_ts/runtime/README.md). The path is the only
// line on stdout; everything else goes to stderr. Run it in the dev shell (`nix develop`):
//
//   export BIG_NDK_TS_RUNTIME=$(deno run --allow-all x/big-ndk-ts-runtime.ts)
//
// When `BIG_NDK_TS_RUNTIME` is already set, that file is checked and its path printed. Otherwise the
// runtime is kept under Cargo's target directory, in `big_ndk_ts/<sha256>.wasm`. The SHA-256 is
// pinned, and any file that does not match it is an error.
//
// A build downloads the 195 MB WASI SDK and needs about 2 GB of disk, all of it removed afterwards.

import { $ } from "./utils.ts";

type Path = ReturnType<typeof $.path>;

const upstream = "https://github.com/andreiltd/componentize-qjs";
const wasiSdk = {
  url:
    "https://github.com/WebAssembly/wasi-sdk/releases/download/wasi-sdk-35/wasi-sdk-35.0-x86_64-linux.tar.gz",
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

const root = $.relativeDir("../");
const recipe = root.join("src/big_ndk_ts/runtime");

/** The absolute path of a runtime whose SHA-256 is the pinned one, built if there is none yet. */
export async function bigNdkTsRuntime(): Promise<string> {
  const pinned = (await recipe.join("componentize-qjs-runtime.sha256")
    .readText()).split(/\s/)[0];

  const given = Deno.env.get("BIG_NDK_TS_RUNTIME");
  if (given) {
    const runtime = $.path(given).resolve();
    await verify(runtime, pinned);
    return runtime.toString();
  }

  const metadata = await $`cargo metadata --locked --no-deps --format-version 1`
    .json<{ target_directory: string }>();
  const cache = $.path(metadata.target_directory).join("big_ndk_ts");
  await cache.mkdir({ recursive: true });
  const runtime = cache.join(`${pinned}.wasm`);

  // One build at a time: a second caller waits here and then finds the first one's result. The
  // system drops the lock when the process ends, however it ends.
  using lock = await Deno.open(cache.join("lock").toString(), {
    create: true,
    write: true,
  });
  await lock.lock(true);

  if (await runtime.exists()) {
    await verify(runtime, pinned);
    return runtime.toString();
  }

  // A fixed name, so what an interrupted build left behind is found and removed by the next one.
  const work = cache.join("build");
  await discard(work);
  await work.mkdir();
  try {
    const built = await build(work);
    await verify(built, pinned);
    // Same directory tree, so the rename is atomic: the cache never holds a partial runtime.
    await Deno.rename(built.toString(), runtime.toString());
  } finally {
    await discard(work);
  }
  return runtime.toString();
}

async function build(work: Path): Promise<Path> {
  if (Deno.build.os !== "linux" || Deno.build.arch !== "x86_64") {
    throw new Error(
      `the runtime's pinned WASI SDK is for x86_64 Linux, not ${Deno.build.arch} ${Deno.build.os}: ` +
        "build it there and set BIG_NDK_TS_RUNTIME to a copy",
    );
  }

  const script = recipe.join("build.sh");
  // `build.sh` refuses any other commit, so it holds the pin.
  const commit = (await script.readText()).match(/^pinned=([0-9a-f]{40})$/m)
    ?.[1];
  if (!commit) throw new Error(`${script} names no pinned commit`);

  const sdk = await timed("WASI SDK", () => fetchSdk(work));
  const checkout = work.join("componentize-qjs");
  await timed("componentize-qjs checkout", async () => {
    await $`git init --quiet ${checkout}`;
    await $`git fetch --quiet --depth 1 ${upstream} ${commit}`.cwd(checkout);
    await $`git -c advice.detachedHead=false checkout --quiet FETCH_HEAD`
      .cwd(checkout);
  });

  const out = work.join("componentize_qjs_runtime.wasm");
  const libraries = await loaderPath(sdk, work.join("lib"));
  await timed("runtime build", async () => {
    await $`bash ${script} ${checkout} ${out} 1>&2`
      .env({ WASI_SDK: sdk.toString(), LD_LIBRARY_PATH: libraries });
  });
  return out;
}

/** Downloads the WASI SDK and unpacks it only once its archive has the pinned SHA-256. */
async function fetchSdk(work: Path): Promise<Path> {
  const archive = work.join("wasi-sdk.tar.gz");
  $.logStep("Downloading", wasiSdk.url);
  await download(wasiSdk.url, archive);
  await verify(archive, wasiSdk.sha256);

  const sdk = work.join("wasi-sdk");
  await sdk.mkdir();
  await $`tar -xzf ${archive} -C ${sdk} --strip-components=1`;
  await archive.remove();
  return sdk;
}

/**
 * Downloads a file in parallel ranges, each on its own connection (HTTP/2 would put them all on one).
 * GitHub's release host can hold a connection to 20 KB/s, which makes the SDK a three-hour download,
 * while each further connection gets as much again.
 */
async function download(url: string, to: Path): Promise<void> {
  const head = await fetch(url, { method: "HEAD" });
  const size = Number(head.headers.get("content-length"));
  if (!head.ok || !size) throw new Error(`${url} answered ${head.status}`);
  const connections = 32;
  const length = Math.ceil(size / connections);
  await Deno.create(to.toString()).then((file) => file.close());
  using client = Deno.createHttpClient({ http2: false });
  await Promise.all(Array.from({ length: connections }, async (_, index) => {
    const start = index * length;
    const end = Math.min(start + length, size) - 1;
    const response = await fetch(url, {
      client,
      headers: { range: `bytes=${start}-${end}` },
    });
    if (response.status !== 206 || !response.body) {
      throw new Error(`${url} answered ${response.status} to a range`);
    }
    const file = await Deno.open(to.toString(), { write: true });
    await file.seek(start, Deno.SeekMode.Start);
    await response.body.pipeTo(file.writable);
  }));
}

/**
 * The `LD_LIBRARY_PATH` under which the SDK's clang and libclang load. Where the system already has
 * what they need it is the current one. Otherwise `links` is added to it, holding only the missing
 * libraries: whole package directories would also change what the other tools of the build load.
 */
async function loaderPath(sdk: Path, links: Path): Promise<string | undefined> {
  const current = Deno.env.get("LD_LIBRARY_PATH");
  const binaries = [sdk.join("bin/clang"), sdk.join("lib/libclang.so")];
  const missing = await missingLibraries(binaries, current);
  if (missing.length === 0) return current;

  $.logStep("Missing for the WASI SDK:", missing.join(", "));
  const install = "install them, or run this where `nix` is available";
  if (!(await $.commandExists("nix"))) {
    throw new Error(`the WASI SDK needs ${missing.join(", ")}: ${install}`);
  }
  await links.mkdir();
  for (const library of missing) {
    const name = nixPackages[library];
    if (!name) throw new Error(`the WASI SDK needs ${library}: ${install}`);
    // The nixpkgs this repository's flake.lock pins, so its glibc is the dev shell's.
    const store =
      await $`nix --extra-experimental-features ${"nix-command flakes"} build --inputs-from ${root} --no-link --print-out-paths ${`nixpkgs#${name}`}`
        .text();
    await links.join(library).symlinkTo(
      $.path(store).join("lib", library).toString(),
    );
  }

  const extended = current ? `${current}:${links}` : links.toString();
  const still = await missingLibraries(binaries, extended);
  if (still.length > 0) {
    throw new Error(`the WASI SDK still lacks ${still.join(", ")}`);
  }
  return extended;
}

async function missingLibraries(
  binaries: Path[],
  libraryPath: string | undefined,
): Promise<string[]> {
  const listing = await $`ldd ${binaries}`
    .env({ LD_LIBRARY_PATH: libraryPath }).text();
  return [
    ...new Set(
      [...listing.matchAll(/^\s*(\S+) => not found/gm)].map((match) =>
        match[1]
      ),
    ),
  ];
}

/** Removes a build's directory, and the target directory mbx keeps for its checkout elsewhere. */
async function discard(work: Path): Promise<void> {
  if (await $.commandExists("mbx")) {
    // A managed target outlives its checkout. mbx records it under the checkout's real path, and
    // `work` usually goes through the repository's `target` link.
    const real = $.path(await Deno.realPath(work.parentOrThrow().toString()));
    await $`mbx clean --under ${real.join(work.basename())} 1>&2`;
  }
  if (await work.exists()) await work.remove({ recursive: true });
}

async function verify(file: Path, expected: string): Promise<void> {
  const actual = (await $`sha256sum ${file}`.text()).split(/\s/)[0];
  if (actual !== expected) {
    throw new Error(`${file} has SHA-256 ${actual}, expected ${expected}`);
  }
}

async function timed<T>(name: string, step: () => Promise<T>): Promise<T> {
  const start = performance.now();
  const result = await step();
  $.logStep(
    "Finished",
    `${name} in ${((performance.now() - start) / 1000).toFixed(1)} s`,
  );
  return result;
}

if (import.meta.main) console.log(await bigNdkTsRuntime());
