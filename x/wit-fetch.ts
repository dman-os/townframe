#!/usr/bin/env node

// Refreshes the checked-in WIT dependencies: `wash wit fetch` in every crate with a `wkg.lock` or
// `wkg.toml`, then one copy of each distinct package in `src/wit_deps`, with a relative link to it
// from each `src/<crate>/wit/deps`. A package that another crate here owns is linked to that crate's
// `wit` instead. Run it after changing one of those files or what a `wit/*.wit` imports.
//
// `--check` touches nothing and needs no network: it compares the locks with the links.

import { createHash } from "node:crypto";
import {
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  readlinkSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { $, root, run } from "./utils.ts";

const store = "src/wit_deps";

process.chdir(root);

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
  readdirSync(path, { withFileTypes: true }).sort((a, b) =>
    a.name < b.name ? -1 : 1,
  );
const directories = (path: string) =>
  sorted(path)
    .filter((entry) => entry.isDirectory())
    .map((entry) => entry.name);
const read = (path: string) => readFileSync(path, "utf8");
const remove = (path: string) => rmSync(path, { recursive: true });
const depsOf = (crate: string) => `src/${crate}/wit/deps`;

// `wkg.toml` and `wkg.lock` use a small part of TOML: a table's header or one `key = value` on a
// line. A line that is anything else stops the script, since what it says would be missed.
function lines(path: string): string[] {
  return read(path)
    .split("\n")
    .filter((line) => line !== "" && !line.startsWith("#"));
}

function overrides(path: string): [name: string, directory: string][] {
  const [header, ...entries] = lines(path);
  if (header !== "[overrides]") throw new Error(`${path}: ${header}`);
  return entries.map((line) => {
    const entry = line.match(/^"([^"]+)" = \{ path = "([^"]+)" \}$/);
    if (!entry) throw new Error(`${path}: cannot read ${line}`);
    return [entry[1], entry[2]];
  });
}

function lockedPackages(path: string): [name: string, version: string][] {
  const [format, ...rest] = lines(path);
  if (format !== "version = 1") throw new Error(`${path}: ${format}`);
  const packages: [string, string][] = [];
  let name = "";
  for (const line of rest) {
    if (/^\[\[packages(\.versions)?\]\]$/.test(line)) continue;
    const entry = line.match(
      /^(name|registry|requirement|version|digest) = "([^"]+)"$/,
    );
    if (!entry) throw new Error(`${path}: cannot read ${line}`);
    if (entry[1] === "name") name = entry[2];
    if (entry[1] === "version") packages.push([name, entry[2]]);
  }
  return packages;
}

// Where a link must point when the crate's `wkg.toml` overrides the package with a directory of this
// repository, else undefined. The path there is relative to the crate, two levels above the link.
function ownerLink(crate: string, link: string): string | undefined {
  const config = `src/${crate}/wkg.toml`;
  if (!existsSync(config)) return undefined;
  const unversioned = link.replace(/-\d.*$/, "");
  const owner = overrides(config).find(
    ([name]) => name.replace(":", "-") === unversioned,
  );
  return owner && `../../${owner[1]}`;
}

const crates = directories("src").filter(
  (name) =>
    existsSync(`src/${name}/wkg.toml`) || existsSync(`src/${name}/wkg.lock`),
);

async function fetchPackages() {
  // Every link goes first, so that no fetch can read or write the store through one.
  for (const name of directories("src")) {
    if (existsSync(depsOf(name))) remove(depsOf(name));
  }
  for (const crate of crates) {
    const cwd = `${root}/src/${crate}`;
    console.log(`== wash wit fetch in ${crate} ==`);
    await run($`wash wit fetch`, {
      cwd,
      env: { WKG_CONFIG_FILE: `${root}/.config/wkg.toml` },
    });
    if (crate === "btress_auth") await run($`node patch-wit-deps.mjs`, { cwd });
  }
}

// Replaces the fetched packages with links, to their owner or to the store. wash cuts a package that
// a crate reaches only through another one down to what is used, so one version can have several
// contents; those are told apart by a digest in the directory name.
function linkPackages() {
  type Variant = { files: [name: string, text: string][]; links: string[] };
  const packages = new Map<string, Map<string, Variant>>();
  for (const crate of crates) {
    if (!existsSync(depsOf(crate))) continue;
    for (const { name } of sorted(depsOf(crate))) {
      const link = `${depsOf(crate)}/${name}`;
      const owner = ownerLink(crate, name);
      if (owner) {
        remove(link);
        symlinkSync(owner, link);
        continue;
      }
      const files = sorted(link).map((file): [string, string] => [
        file.name,
        tagBareDocFences(read(`${link}/${file.name}`)),
      ]);
      const digest = createHash("sha256")
        .update(JSON.stringify(files))
        .digest("hex")
        .slice(0, 8);
      const variants = packages.get(name) ?? new Map<string, Variant>();
      packages.set(name, variants);
      const variant = variants.get(digest) ?? { files, links: [] };
      variants.set(digest, variant);
      variant.links.push(link);
    }
  }

  for (const name of directories(store)) remove(`${store}/${name}`);
  for (const [name, variants] of packages) {
    for (const [digest, { files, links }] of variants) {
      const stored = variants.size === 1 ? name : `${name}-${digest}`;
      mkdirSync(`${store}/${stored}`);
      for (const [file, text] of files) {
        writeFileSync(`${store}/${stored}/${file}`, text);
      }
      for (const link of links) {
        remove(link);
        symlinkSync(`../../../wit_deps/${stored}`, link);
      }
    }
  }
}

// A lock names the packages a crate's own WIT imports, not those they import in turn, and the
// digest it records is of the published binary rather than of the WIT printed from it. So this
// finds a missing or outdated version, not an edited file.
function check(): string[] {
  const problems: string[] = [];
  const unused = new Set(directories(store));
  const stored = new Set(unused);
  for (const crate of crates) {
    const links = existsSync(depsOf(crate)) ? sorted(depsOf(crate)) : [];
    for (const entry of links) {
      const link = `${depsOf(crate)}/${entry.name}`;
      const target = entry.isSymbolicLink() ? readlinkSync(link) : "";
      const owner = ownerLink(crate, entry.name);
      if (owner) {
        if (target !== owner || !existsSync(link)) {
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
    if (!existsSync(lockPath)) continue;
    for (const [name, version] of lockedPackages(lockPath)) {
      const wanted = `${name.replace(":", "-")}-${version}`;
      if (!links.some((link) => link.name === wanted)) {
        problems.push(
          `${lockPath} has ${name}@${version}, which ${depsOf(crate)} does not`,
        );
      }
    }
  }
  for (const directory of unused) {
    problems.push(`${store}/${directory} is not linked from any crate`);
  }
  return problems;
}

if (!process.argv.includes("--check")) {
  await fetchPackages();
  linkPackages();
}
const problems = check();
if (problems.length > 0) {
  console.error(problems.join("\n"));
  console.error("run x/wit-fetch.ts in the dev shell and commit the result");
  process.exit(1);
}
