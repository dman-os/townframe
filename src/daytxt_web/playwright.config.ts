import { defineConfig, devices } from "@playwright/test";

// `x/daytxt-web.ts` builds the shared composition + counter guest and then serves it, so
// the server's first start includes a cold wasm32 build.
const port = Number(process.env.DAYTXT_WEB_PORT ?? "4518");

// A site that is already running somewhere, such as a deployed release. Nothing is built or started
// for it, and specs that need test packages or a local relay cannot pass against it.
const deployed = process.env.DAYTXT_WEB_URL;

export default defineConfig({
  testDir: "./e2e",
  fullyParallel: false,
  forbidOnly: Boolean(process.env.CI),
  reporter: "list",
  // Every page load boots the node worker before the shell mounts: about 10 s alone, and
  // 30 to 50 s on a CI machine that two browsers share, before the test itself has done anything.
  timeout: 120_000,
  use: {
    baseURL: deployed ?? `http://127.0.0.1:${port}`,
    browserName: "chromium",
    ...devices["Desktop Chrome"],
    trace: "retain-on-failure",
  },
  webServer: deployed
    ? undefined
    : {
        command: "deno run --allow-all ../../x/daytxt-web.ts",
        // The trapper package is what the sync-export trap spec opens (`e2e/trap.spec.ts`).
        env: {
          HOST: "127.0.0.1",
          PORT: String(port),
          DAYTXT_WEB_TRAPPER: "1",
        },
        url: `http://127.0.0.1:${port}/`,
        reuseExistingServer: !process.env.CI,
        stdout: "pipe",
        stderr: "pipe",
        timeout: 20 * 60 * 1000,
      },
});
