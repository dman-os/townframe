import { defineConfig, devices } from "@playwright/test";

// `x/big-node-web.ts` builds the wasm32 host and serves the page. The first start includes a cold
// wasm32 build (which compiles SQLite's C amalgamation).
const port = Number(process.env.BIG_NODE_WEB_PORT ?? "4522");

export default defineConfig({
  testDir: "./e2e",
  fullyParallel: false,
  // a cold start builds wasm32, and the node boots its services in the worker
  timeout: 6 * 60 * 1000,
  forbidOnly: Boolean(process.env.CI),
  reporter: "list",
  use: {
    baseURL: `http://127.0.0.1:${port}`,
    browserName: "chromium",
    ...devices["Desktop Chrome"],
    trace: "retain-on-failure",
    // The `#net` fixture serves HTTPS with a certificate it signs itself.
    ignoreHTTPSErrors: true,
    // ... at `net.example.org`, which it resolves to itself: a permbind names no private address,
    // and where a public name resolves is the browser's own affair.
    launchOptions: {
      args: ["--host-resolver-rules=MAP net.example.org 127.0.0.1"],
    },
  },
  webServer: {
    // BIG_NODE_WEB_DEV=1 serves the lighter wasm-dev build, for debug cycles.
    command: `deno run --allow-all ../../x/big-node-web.ts${
      process.env.BIG_NODE_WEB_DEV ? " --dev" : ""
    }${process.env.BIG_NODE_WEB_SERVE_ONLY ? " --serve-only" : ""}`,
    env: { HOST: "127.0.0.1", PORT: String(port) },
    url: `http://127.0.0.1:${port}/`,
    reuseExistingServer: !process.env.CI,
    stdout: "pipe",
    stderr: "pipe",
    timeout: 20 * 60 * 1000,
  },
});
