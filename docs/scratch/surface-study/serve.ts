#!/usr/bin/env -S deno run --allow-net --allow-read --allow-env
// Serves the surface study: `PORT=8123 docs/scratch/surface-study/serve.ts`. The plates and
// Goudy are the app's own files, so nothing is copied here.
const here = new URL("./", import.meta.url);
const roots: [string, URL][] = [
  ["/plates/", new URL("../../../src/micro_shell/assets/plates/", here)],
  ["/app-fonts/", new URL("../../../src/clay_dioxus_kit/assets/fonts/", here)],
  ["/", here],
];
const types: Record<string, string> = {
  html: "text/html; charset=utf-8",
  css: "text/css; charset=utf-8",
  js: "text/javascript; charset=utf-8",
  woff2: "font/woff2",
  webp: "image/webp",
};
Deno.serve(
  {
    hostname: Deno.env.get("HOST") ?? "127.0.0.1",
    port: Number(Deno.env.get("PORT") ?? "8123"),
  },
  async (request) => {
    const path = new URL(request.url).pathname;
    const [prefix, root] = roots.find(([prefix]) => path.startsWith(prefix))!;
    const name = path.slice(prefix.length) || "index.html";
    // `URL` has already resolved `..`, so a path cannot leave its root.
    const body = await Deno.readFile(new URL(name, root)).catch(() => null);
    if (!body) return new Response("Not found", { status: 404 });
    return new Response(body, {
      headers: {
        "content-type": types[name.split(".").pop()!] ?? "text/plain",
        "cache-control": "no-store",
      },
    });
  },
);
