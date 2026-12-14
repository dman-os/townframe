import { build } from "esbuild";
import { cp, mkdir, readdir, writeFile } from "node:fs/promises";
import { execFileSync } from "node:child_process";

await mkdir("dist", { recursive: true });
// This first fixture uses .txt files. Keep JS-regexp Shiki and the actual theme, but do not
// bake hundreds of unrelated grammars or a nested Oniguruma Wasm engine into the spike.
const plaintext = {
  name: "plain-text-fixture",
  setup(build) {
    build.onResolve(
      { filter: /^shiki\/(langs|engine\/oniguruma|wasm)$/ },
      ({ path }) => ({ path, namespace: "unused" }),
    );
    build.onLoad({ filter: /.*/, namespace: "unused" }, ({ path }) => ({
      contents: path === "shiki/langs"
        ? "export const bundledLanguages = {}"
        : 'throw Error("Oniguruma is outside this plain-text fixture")',
    }));
  },
};
const options = {
  bundle: true,
  platform: "browser",
  target: "es2022",
  format: "esm",
  plugins: [plaintext],
  logLevel: "warning",
};
await build({
  ...options,
  entryPoints: ["guest.mjs"],
  outfile: "dist/guest.mjs",
  external: ["lab:pierre/dom"],
  minify: true,
});
await build({
  ...options,
  entryPoints: ["upstream.mjs"],
  outfile: "dist/upstream.mjs",
  minify: true,
});
execFileSync("node_modules/.bin/componentize-qjs", [
  "--wit",
  "pierre.wit",
  "--js",
  "dist/guest.mjs",
  "--sync",
  "--stub-wasi",
  "-o",
  "dist/pierre.wasm",
], { stdio: "inherit" });
execFileSync("node_modules/.bin/jco", [
  "transpile",
  "dist/pierre.wasm",
  "--instantiation",
  "async",
  "--no-nodejs-compat",
  "-b",
  "0",
  "-o",
  "dist/component",
  "-q",
], { stdio: "inherit" });
const modules = (await readdir("dist/component")).filter((name) =>
  name.endsWith(".wasm")
);
await writeFile(
  "dist/modules.js",
  `export default ${JSON.stringify(modules)};\n`,
);
for (
  const file of [
    "index.html",
    "page.mjs",
    "host.mjs",
    "fixture.mjs",
    "style.css",
  ]
) await cp(file, `dist/${file}`);
