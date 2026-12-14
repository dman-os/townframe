// One throwaway Wasmtime process, only on loopback. No Townframe grants or browser here.
import { spawn } from "node:child_process";
import { once } from "node:events";
import { readFileSync } from "node:fs";
import { createInterface } from "node:readline";

import { createServer } from "node:http";
import { createHash } from "node:crypto";
import assert from "node:assert/strict";

const port = Number(process.env.PASEO_PORT);
if (!port || !Number(process.env.PASEO_PORT2)) {
  throw new Error("Pass both assigned ports");
}
let cancelled = false;
const fixtures = createServer((req, res) => {
  if (req.url === "/denied") {
    res.writeHead(403, { "Content-Type": "application/json" });
    return res.end('{"error":"Denied"}');
  }
  if (req.url === "/timeout") {
    res.on("close", () => {
      cancelled = !res.writableEnded;
    });
    return setTimeout(() => res.end("late"), 500).unref();
  }
  const data = "a".repeat(17446);
  res.setHeader("Content-Length", data.length);
  res.write(data.slice(0, 43));
  setTimeout(() => res.end(data.slice(43)), 75);
});
fixtures.listen(Number(process.env.PASEO_PORT2), "127.0.0.1");
await once(fixtures, "listening");
const start = performance.now();
const server = spawn("wasmtime", [
  "serve",
  "--addr",
  `127.0.0.1:${port}`,
  "-Sp3",
  "-Wcomponent-model-async",
  "linked.wasm",
]);
const exit = once(server, "exit");
function sample(label) {
  const mem = readFileSync(`/proc/${server.pid}/smaps_rollup`, "utf8");
  console.error(
    label,
    Math.round(performance.now() - start),
    "ms",
    mem.match(/^(Rss|Pss):.*$/gm),
  );
}
const ready = Promise.withResolvers();
for (const stream of [server.stdout, server.stderr]) {
  createInterface({ input: stream }).on("line", (line) => {
    console.error(line);
    if (line.includes("Serving HTTP on")) ready.resolve();
  });
}
try {
  await Promise.race([
    ready.promise,
    exit.then(() => {
      throw new Error("serve failed");
    }),
  ]);
  sample("ready");
  for (const test of process.argv.slice(2)) {
    const response = await fetch(`http://127.0.0.1:${port}/${test}`, {
      signal: AbortSignal.timeout(20000),
    });
    assert.equal(response.status, 200);
    const { result, trace, error } = await response.json();
    sample(test);
    console.log(test, JSON.stringify({ trace, error }));
    if (test === "live") {
      const digest = createHash("sha256").update(result.patch).digest("hex");
      console.log(result.title, result.next, digest);
      assert.equal(result.base, "2de3b1b1cb30ad905e19e6c4c870d4e7defe9aa6");
      assert.equal(result.head, "36a97982cc47861bfdc8b4249edf1fcff059a246");
      assert.deepEqual(result.commits, [
        "1ab8882007201cbcb5e282e58af80bb01918e93c",
        result.head,
      ]);
      assert.equal(result.files.length, 5);
      assert.equal(
        result.files[0],
        "docs/adrs/022-authority-actors-capabilities-and-grants.md",
      );
      assert.match(result.patch, /^@@ -117,6 \+117,8 @@/);
      assert.equal(
        digest,
        "5314411b2198ed2a02ec8eaed1f82757c27c83eda10e504086c4177ecbdd385b",
      );
      const next = new URL(result.next);
      assert.equal(next.origin, "https://api.github.com");
      assert.equal(next.pathname, "/repositories/943015181/pulls/563/files");
      assert.equal(next.searchParams.get("page"), "2");
      assert.equal(trace.length, 5);
      assert.ok(trace.every((step) => step.status === 200));
    } else if (test === "split") assert.equal(result, 17446);
    else if (test === "early-drop") console.log("early drop received", result);
    else if (test === "denied") {
      assert.equal(trace[0].status, 403);
      assert.equal(error, "InsufficientScopeError");
    } else if (test === "timeout") {
      assert.match(trace[0].cancel, /cancelled/);
      assert.match(error, /Timeout/);
    } else assert.equal(result, "hello");
  }
  if (process.argv.includes("timeout")) {
    console.log("fixture observed disconnect before reply:", cancelled);
  }
} finally {
  fixtures.close();
  server.kill("SIGINT");
  const force = setTimeout(() => server.kill("SIGKILL"), 3000);
  await exit;
  clearTimeout(force);
}
