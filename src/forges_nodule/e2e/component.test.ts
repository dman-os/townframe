// The forges nodule as a component: built against a loopback GitHub fixture, served by
// `wasmtime serve`, and called over HTTP the way the host's dispatch calls it. Wasmtime's own
// `wasi:http` client stands in for the host's egress, so a refusal is the fixture answering with
// the egress's 403 envelope.
//
// Needs `PASEO_PORT` (the component) and `PASEO_PORT2` (the fixture), `BIG_NDK_TS_RUNTIME` (the
// pinned componentize-qjs runtime) and `wasmtime` on `PATH` or in `WASMTIME`.
import assert from "node:assert/strict";
import { type ChildProcess, spawn } from "node:child_process";
import { once } from "node:events";
import { readFileSync } from "node:fs";
import { createServer, type Server } from "node:http";
import { createInterface } from "node:readline";
import { after, before, test } from "node:test";
import { fileURLToPath } from "node:url";
import { type Implementation, serve } from "@townframe/big_ndk_ts";
import {
  GitHubFixture,
  HEAD,
  NUMBER,
  PUSHED,
  REPO_ID,
} from "../src/fixture.ts";
import { githubReads } from "../src/github.ts";
import { component } from "../tools/build.ts";

const port = Number(process.env.PASEO_PORT);
const fixturePort = Number(process.env.PASEO_PORT2);
if (!port || !fixturePort || !process.env.BIG_NDK_TS_RUNTIME) {
  throw new Error("set PASEO_PORT, PASEO_PORT2 and BIG_NDK_TS_RUNTIME");
}
const ORIGIN = `http://127.0.0.1:${fixturePort}`;
// biome-ignore lint/suspicious/noExplicitAny: the assertions walk an answer's JSON freely.
type Json = any;

const REPO = {
  forge: "github",
  instance: "github.com",
  path: "dman-os/townframe",
};
const CAPABILITY = "cap-e2e";
const packageDir = fileURLToPath(new URL("..", import.meta.url));

/** What the fixture server answers with: GitHub, or one of the ways a read goes wrong. */
type Mode =
  | "github"
  | "missing-authority"
  | "denied"
  | "hang"
  | "stall-body"
  | "oversized";
let mode: Mode = "github";
let fixture = new GitHubFixture(ORIGIN);
/** The `x-nodule-capability` of every request the fixture saw. */
const capabilities: (string | undefined)[] = [];
/** Resolves once a request the fixture left hanging is closed by the component. */
let hungUp = Promise.withResolvers<void>();

let fixtureServer: Server;
let wasmtime: ChildProcess;
/** What `wasmtime serve` logged, such as the `internal-error` of a failed call. */
const wasmtimeLog: string[] = [];

before(async () => {
  const wasm = component(ORIGIN);
  fixtureServer = createServer((request, response) => {
    capabilities.push(
      request.headers["x-nodule-capability"] as string | undefined,
    );
    response.on("error", () => {});
    switch (mode) {
      case "github": {
        const answer = fixture.answer({
          method: request.method as string,
          path: request.url as string,
          headers: new Headers(request.headers as Record<string, string>),
        });
        // Split across writes, so the component reads a body that arrives in pieces.
        const body = Buffer.from(answer.body);
        response.writeHead(answer.status, {
          ...answer.headers,
          "content-length": String(body.length),
        });
        response.write(body.subarray(0, 7));
        setTimeout(() => response.end(body.subarray(7)), 20);
        return;
      }
      case "missing-authority":
      case "denied":
        response.writeHead(403, { "content-type": "application/json" });
        response.end(
          JSON.stringify(
            mode === "denied"
              ? { error: "Denied", message: "no permbind covers 127.0.0.1" }
              : {
                  error: "MissingAuthority",
                  message: "forges is not granted github",
                  operationError: {
                    Context: {
                      MissingAuthority: {
                        cartridge: "forges",
                        permbind: "github",
                        request: null,
                      },
                    },
                  },
                },
          ),
        );
        return;
      case "hang":
        response.on("close", () => hungUp.resolve());
        return;
      case "stall-body":
        // Headers and the start of a body, then nothing: the read in flight is of the body.
        response.on("close", () => hungUp.resolve());
        response.writeHead(200, {
          "content-type": "application/json",
          "content-length": "100",
        });
        response.write("[");
        return;
      case "oversized": {
        response.writeHead(200, { "content-type": "application/json" });
        const chunk = Buffer.alloc(1024 * 1024, 0x20);
        let left = 17;
        const more = () => {
          while (left > 0) {
            left--;
            if (!response.write(chunk)) {
              response.once("drain", more);
              return;
            }
          }
          response.end();
        };
        more();
        return;
      }
    }
  });
  fixtureServer.listen(fixturePort, "127.0.0.1");
  await once(fixtureServer, "listening");

  wasmtime = spawn(
    process.env.WASMTIME ?? "wasmtime",
    [
      "serve",
      "-Sp3",
      "-Scli",
      "-Wcomponent-model-async",
      "--addr",
      `127.0.0.1:${port}`,
      wasm,
    ],
    { cwd: packageDir, stdio: ["ignore", "pipe", "pipe"] },
  );
  const ready = Promise.withResolvers<void>();
  for (const stream of [wasmtime.stdout, wasmtime.stderr]) {
    createInterface({ input: stream as NodeJS.ReadableStream }).on(
      "line",
      (line) => {
        if (line.includes("Serving HTTP on")) {
          ready.resolve();
        } else {
          wasmtimeLog.push(line);
          process.stderr.write(`wasmtime: ${line}\n`);
        }
      },
    );
  }
  wasmtime.once("exit", (code) =>
    ready.reject(new Error(`wasmtime serve exited with ${code}`)),
  );
  await ready.promise;
});

after(async () => {
  fixtureServer?.close();
  if (wasmtime && wasmtime.exitCode === null) {
    const exited = once(wasmtime, "exit");
    wasmtime.kill("SIGINT");
    await exited;
  }
});

/** Calls the component's method `name`, as the host's dispatch would. */
async function call(
  name: string,
  input: unknown,
  headers: Record<string, string> = {},
): Promise<{ status: number; json: Json }> {
  const response = await fetch(
    `http://127.0.0.1:${port}/xrpc/org.example.forges.${name}`,
    {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "x-nodule-capability": CAPABILITY,
        ...headers,
      },
      body: JSON.stringify(input),
    },
  );
  const text = await response.text();
  // A failed call is Wasmtime's own error page, not JSON.
  const json =
    response.headers.get("content-type") === "application/json"
      ? JSON.parse(text)
      : text;
  return { status: response.status, json };
}

/** What the nodule answers natively, under Node, for the same read of a fresh fixture. */
async function native(
  name: string,
  input: unknown,
): Promise<{ status: number; json: Json }> {
  const reference = new GitHubFixture(ORIGIN);
  const routes = new Map<string, Implementation>(
    githubReads({ instance: "github.com", api: ORIGIN }).map((it) => [
      it.nsid,
      it,
    ]),
  );
  const body = new TextEncoder().encode(JSON.stringify(input));
  const answer = await serve(
    routes,
    {
      method: "POST",
      path: `/xrpc/org.example.forges.${name}`,
      headers: new Headers(),
      body: async () => body,
    },
    async (url, init) => {
      const it = reference.answer({
        method: init.method,
        path: url.pathname + url.search,
        headers: init.headers,
      });
      return new Response(it.body, { status: it.status, headers: it.headers });
    },
  );
  return {
    status: answer.status,
    json: JSON.parse(new TextDecoder().decode(answer.body)),
  };
}

function reset(next: Mode = "github") {
  mode = next;
  fixture = new GitHubFixture(ORIGIN);
  capabilities.length = 0;
}

test("answers as the nodule does natively, page after page", async () => {
  reset();
  const first = {
    repo: REPO,
    number: NUMBER,
    commits: { perPage: 2 },
    files: { perPage: 1 },
  };
  const answer = await call("getPullRequest", first);
  assert.equal(answer.status, 200, JSON.stringify(answer.json));
  assert.deepEqual(answer, await native("getPullRequest", first));
  assert.equal(fixture.requests.length, 6);
  // The capability the nodule was called with went on every read, and nothing else did.
  assert.deepEqual(capabilities, Array(6).fill(CAPABILITY));

  const next = {
    repo: REPO,
    number: NUMBER,
    head: HEAD,
    commits: { cursor: answer.json.commits.cursor },
    files: { cursor: answer.json.files.cursor },
  };
  assert.equal(
    next.files.cursor,
    `/repositories/${REPO_ID}/pulls/${NUMBER}/files?per_page=1&page=2`,
  );
  const second = await call("getPullRequest", next);
  assert.equal(second.status, 200, JSON.stringify(second.json));
  assert.deepEqual(second, await native("getPullRequest", next));
  assert.equal(second.json.files.items[0].path, "src/huge.rs");

  const listing = { repo: REPO, state: "all" };
  assert.deepEqual(
    await call("listPullRequests", listing),
    await native("listPullRequests", listing),
  );
});

test("answers the forge's errors and a move during the read", async () => {
  reset();
  fixture.afterPages = () => {
    fixture.head = PUSHED;
  };
  const moved = await call("getPullRequest", { repo: REPO, number: NUMBER });
  assert.deepEqual(
    [moved.status, moved.json.operationError],
    [400, { Moved: { head: PUSHED } }],
  );

  reset();
  fixture.rateLimited = true;
  const limited = await call("getPullRequest", { repo: REPO, number: NUMBER });
  assert.deepEqual(
    [limited.status, limited.json.operationError],
    [400, { RateLimited: { resetAt: "2026-12-14T19:42:10.000Z" } }],
  );

  reset();
  const missing = await call("getPullRequest", { repo: REPO, number: 1 });
  assert.deepEqual(
    [missing.status, missing.json.operationError],
    [400, "NotFound"],
  );
});

test("hands the egress's refusals on, and fails the call on one no grant lifts", async () => {
  reset("missing-authority");
  const refused = await call("listPullRequests", { repo: REPO });
  assert.deepEqual(
    [refused.status, refused.json.operationError],
    [
      400,
      {
        Context: {
          MissingAuthority: {
            request: null,
            cartridge: "forges",
            permbind: "github",
          },
        },
      },
    ],
  );

  reset("denied");
  const denied = await call("listPullRequests", { repo: REPO });
  assert.equal(denied.status, 500);
  assert.ok(
    wasmtimeLog.some((line) => line.includes("no permbind covers 127.0.0.1")),
    wasmtimeLog.join("\n"),
  );
});

test("answers a spent budget as DeadlineExceeded and hangs up on the forge", async () => {
  // Waiting for the answer, then for the rest of its body.
  for (const stall of ["hang", "stall-body"] as const) {
    reset(stall);
    hungUp = Promise.withResolvers<void>();
    const late = await call(
      "listPullRequests",
      { repo: REPO },
      { "x-timeout-ms": "300" },
    );
    assert.deepEqual(
      [late.status, late.json.operationError],
      [400, { Context: "DeadlineExceeded" }],
      stall,
    );
    // The read in flight was cancelled, not left to finish.
    await hungUp.promise;
  }
});

test("reads no input or answer past its size bound", async () => {
  reset();
  const input = await call("listPullRequests", {
    repo: REPO,
    padding: "x".repeat(5 * 2 ** 20),
  });
  assert.deepEqual([input.status, input.json.error], [413, "InvalidRequest"]);
  assert.deepEqual(fixture.requests, []);

  reset("oversized");
  const answer = await call("listPullRequests", { repo: REPO });
  assert.deepEqual(
    [answer.status, answer.json.operationError],
    [400, "Unavailable"],
  );
});

test("stays well under its memory budget", (t) => {
  const status = readFileSync(`/proc/${wasmtime.pid}/status`, "utf8");
  const peak = Number(/^VmHWM:\s+(\d+) kB$/m.exec(status)?.[1]) * 1024;
  t.diagnostic(`wasmtime serve peak RSS: ${(peak / 2 ** 20).toFixed(1)} MiB`);
  assert.ok(peak > 0 && peak < 512 * 2 ** 20);
});
