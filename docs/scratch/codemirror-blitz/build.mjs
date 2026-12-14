import { build } from "esbuild";

await build({
  entryPoints: ["editor.mjs"],
  bundle: true,
  loader: { ".css": "text" },
  platform: "browser",
  target: "es2022",
  format: "iife",
  outfile: "dist/guest.js",
  logLevel: "info",
});
