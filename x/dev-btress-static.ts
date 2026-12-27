#!/usr/bin/env node
// Serve the cargo-leptos site output (target/site) on port 3001.
// The btress_sysadmin SSR HTML references its hydrate assets from
// http://localhost:3001 (see app.rs HydrationScripts root) — the wasm
// component's own /public volume serving does not work, so this static
// server is the fallback. Run alongside the btress server.

import { serve, siteFile } from "./serve.ts";
import { root } from "./utils.ts";

const site = `${root}/src/btress_sysadmin/target/site`;

await serve({ hostname: "127.0.0.1", port: 3001 }, (url) => {
  const name = decodeURIComponent(url.pathname).replace(/^\/+/, "");
  const reply = siteFile(site, name);
  return {
    ...reply,
    headers: {
      ...reply.headers,
      "access-control-allow-origin": "*",
      "cache-control": "no-cache",
    },
  };
});
