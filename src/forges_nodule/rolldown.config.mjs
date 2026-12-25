import { defineConfig } from "rolldown";

// The bundle componentize-qjs embeds. `FORGES_GITHUB_API` set in the environment builds the
// fixture variant the component tests serve a loopback GitHub to; the production bundle reads
// api.github.com.
const fixture = process.env.FORGES_GITHUB_API;

export default defineConfig({
  input: "src/main.ts",
  external: /^wasi:/,
  platform: "neutral",
  // The packages a guest bundles are CommonJS with a `main`, which the neutral platform ignores
  // unless asked; anything left unresolved would only fail inside the component, so it fails here.
  resolve: { mainFields: ["module", "main"] },
  onLog(level, log, handler) {
    if (log.code === "UNRESOLVED_IMPORT") {
      handler("error", log);
    }
    handler(level, log);
  },
  transform: {
    define: fixture ? { FORGES_GITHUB_API: JSON.stringify(fixture) } : {},
  },
  output: {
    codeSplitting: false,
    file: fixture ? "dist/forges_nodule.fixture.js" : "dist/forges_nodule.js",
    format: "esm",
    minify: process.env.MINIFY !== "0",
  },
});
