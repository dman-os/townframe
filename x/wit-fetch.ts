#!/usr/bin/env -S deno run --allow-all

// Refreshes the checked-in WIT dependencies: `wash wit fetch` in every crate with a `wkg.lock` or
// `wkg.toml`, then one copy of each distinct package in `src/wit_deps`, with a relative link to it
// from each `src/<crate>/wit/deps`. A package that another crate here owns is linked to that crate's
// `wit` instead. Run it after changing one of those files or what a `wit/*.wit` imports.
//
// `--check` touches nothing and needs no network: it compares the locks with the links.

import { parse } from "jsr:@std/toml@1.0.11/parse";
import { $ } from "./utils.ts";

const store = "src/wit_deps";

$.chdir(import.meta.resolve("../"));

// `wit_bindgen::generate!` copies WIT doc comments into the generated Rust
// bindings, and rustdoc treats a fenced block in a doc comment as a doctest.
// Upstream packages document examples in untyped fences —
// `wasmcloud:postgres@0.1.1-draft` ships
//
//     /// ```
//     /// SELECT email,username FROM users WHERE uuid=$1;
//     /// ```
//
// — so `cargo test --doc` tries to compile SQL as Rust and fails the build.
// Tag bare doc-comment fences as `text`, which rustdoc renders without
// compiling. This has to happen here rather than in the stored files, because
// the next fetch replaces them.
function tagBareDocFences(source: string): string {
  // Only the *opening* fence of a block may carry an info string; the closing
  // fence must stay bare or CommonMark keeps the block open. Track fence state
  // so the two are told apart.
  let inFence = false;
  return source
    .split("\n")
    .map((line) => {
      const fence = /^([ \t]*(?:\/\/\/|\/\/!)[ \t]*)(```)(.*)$/.exec(line);
      if (!fence) return line;
      if (inFence) {
        inFence = false;
        return line;
      }
      inFence = true;
      if (fence[3].trim() !== "") return line;
      return `${fence[1]}${fence[2]}text`;
    })
    .join("\n");
}

const sorted = (path: string) =>
  [...Deno.readDirSync(path)].sort((a, b) => (a.name < b.name ? -1 : 1));
const exists = (path: string) => $.path(path).existsSync();
const depsOf = (crate: string) => `src/${crate}/wit/deps`;

// Where a link must point when the crate's `wkg.toml` overrides the package with a directory of this
// repository, else undefined. The path there is relative to the crate, two levels above the link.
function ownerLink(crate: string, link: string): string | undefined {
  type Config = { overrides?: Record<string, { path: string }> };
  const config = `src/${crate}/wkg.toml`;
  if (!exists(config)) return undefined;
  const { overrides = {} } = parse(Deno.readTextFileSync(config)) as Config;
  const unversioned = link.replace(/-\d.*$/, "");
  const owner = Object.entries(overrides).find(
    ([name]) => name.replace(":", "-") === unversioned,
  );
  return owner && `../../${owner[1].path}`;
}

const crates = sorted("src")
  .filter((entry) => entry.isDirectory)
  .map((entry) => entry.name)
  .filter(
    (name) => exists(`src/${name}/wkg.toml`) || exists(`src/${name}/wkg.lock`),
  );

async function fetchPackages() {
  // Every link goes first, so that no fetch can read or write the store through one.
  for (const entry of sorted("src")) {
    if (entry.isDirectory && exists(depsOf(entry.name))) {
      await Deno.remove(depsOf(entry.name), { recursive: true });
    }
  }
  for (const crate of crates) {
    const crateDir = $.path(`src/${crate}`).resolve();
    console.log(`== wash wit fetch in ${crate} ==`);
    await $`wash wit fetch`
      .cwd(crateDir)
      .env("WKG_CONFIG_FILE", $.path(".config/wkg.toml").resolve().toString());
    if (crate === "btress_auth") {
      await $`node patch-wit-deps.mjs`.cwd(crateDir);
    }
  }
}

// Replaces the fetched packages with links, to their owner or to the store. wash cuts a package that a crate reaches only through
// another one down to what is used, so one version can have several contents; those are told
// apart by a digest in the directory name.
async function linkPackages() {
  type Variant = { files: [name: string, text: string][]; links: string[] };
  const packages = new Map<string, Map<string, Variant>>();
  for (const crate of crates) {
    if (!exists(depsOf(crate))) continue;
    for (const { name } of sorted(depsOf(crate))) {
      const link = `${depsOf(crate)}/${name}`;
      const owner = ownerLink(crate, name);
      if (owner) {
        await Deno.remove(link, { recursive: true });
        await Deno.symlink(owner, link);
        continue;
      }
      const files = sorted(link).map((file): [string, string] => [
        file.name,
        tagBareDocFences(Deno.readTextFileSync(`${link}/${file.name}`)),
      ]);
      const digest = new Uint8Array(
        await crypto.subtle.digest(
          "SHA-256",
          new TextEncoder().encode(JSON.stringify(files)),
        ),
      )
        .toHex()
        .slice(0, 8);
      const variants = packages.getOrInsertComputed(name, () => new Map());
      variants
        .getOrInsertComputed(digest, () => ({ files, links: [] }))
        .links.push(link);
    }
  }

  for (const entry of sorted(store)) {
    if (entry.isDirectory) {
      await Deno.remove(`${store}/${entry.name}`, { recursive: true });
    }
  }
  for (const [name, variants] of packages) {
    for (const [digest, { files, links }] of variants) {
      const stored = variants.size === 1 ? name : `${name}-${digest}`;
      await Deno.mkdir(`${store}/${stored}`);
      for (const [file, text] of files) {
        await Deno.writeTextFile(`${store}/${stored}/${file}`, text);
      }
      for (const link of links) {
        await Deno.remove(link, { recursive: true });
        await Deno.symlink(`../../../wit_deps/${stored}`, link);
      }
    }
  }
}

// A lock names the packages a crate's own WIT imports, not those they import in turn, and the
// digest it records is of the published binary rather than of the WIT printed from it. So this
// finds a missing or outdated version, not an edited file.
function check(): string[] {
  type Lock = {
    packages?: { name: string; versions: { version: string }[] }[];
  };
  const problems: string[] = [];
  const unused = new Set(
    sorted(store)
      .filter((entry) => entry.isDirectory)
      .map((entry) => entry.name),
  );
  const stored = new Set(unused);
  for (const crate of crates) {
    const links = exists(depsOf(crate)) ? sorted(depsOf(crate)) : [];
    for (const { name, isSymlink } of links) {
      const link = `${depsOf(crate)}/${name}`;
      const target = isSymlink ? Deno.readLinkSync(link) : "";
      const owner = ownerLink(crate, name);
      if (owner) {
        if (target !== owner || !exists(link)) {
          problems.push(`${link} is not a link to ${owner}`);
        }
        continue;
      }
      const directory = target.replace("../../../wit_deps/", "");
      if (!stored.has(directory)) {
        problems.push(`${link} is not a link to a package in ${store}`);
      }
      unused.delete(directory);
    }
    const lockPath = `src/${crate}/wkg.lock`;
    if (!exists(lockPath)) continue;
    const lock = parse(Deno.readTextFileSync(lockPath)) as Lock;
    for (const { name, versions } of lock.packages ?? []) {
      for (const { version } of versions) {
        const wanted = `${name.replace(":", "-")}-${version}`;
        if (!links.some((link) => link.name === wanted)) {
          problems.push(
            `${lockPath} has ${name}@${version}, which ${depsOf(
              crate,
            )} does not`,
          );
        }
      }
    }
  }
  for (const directory of unused) {
    problems.push(`${store}/${directory} is not linked from any crate`);
  }
  return problems;
}

if (!$.argv.includes("--check")) {
  await fetchPackages();
  await linkPackages();
}
const problems = check();
if (problems.length > 0) {
  console.error(problems.join("\n"));
  console.error("run x/wit-fetch.ts in the dev shell and commit the result");
  Deno.exit(1);
}
