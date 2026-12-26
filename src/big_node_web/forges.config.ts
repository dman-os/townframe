import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// An explicit suite: unlike the ordinary node specs this needs a componentized JS service.
if (!process.env.BIG_NDK_TS_RUNTIME) throw new Error("set BIG_NDK_TS_RUNTIME");
export default defineConfig(base, {
  testMatch: "**/forges.proof.ts",
  use: { ignoreHTTPSErrors: false },
});
