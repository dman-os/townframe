import assert from "node:assert/strict";
import { test } from "node:test";
import { Context, type Send } from "./context.ts";
import {
  type Answer,
  type Implementation,
  implement,
  serve,
} from "./nodule.ts";
import {
  defineOperation,
  InvalidInput,
  OperationError,
  read,
} from "./operation.ts";
import { Refused } from "./refusal.ts";

const echo = defineOperation<
  { text: string },
  { text: string },
  { Empty: undefined; TooLong: { max: number } }
>({
  nsid: "org.example.test.echo",
  input(value) {
    const input = read.object(value, "input");
    return { text: read.string(input.text, "text") };
  },
});

const REQUEST_ID = "0b5f7c3e-8f1a-4c2b-9d3e-123456789abc";

/** Serves one request to `handler` as `echo`, with `send` behind its `Context.fetch`. */
async function call(
  handler: (cx: Context, input: { text: string }) => Promise<{ text: string }>,
  request: {
    path?: string;
    method?: string;
    headers?: Record<string, string>;
    body?: string;
  } = {},
  send: Send = () => assert.fail("unexpected fetch"),
): Promise<Answer & { json: unknown }> {
  const routes = new Map<string, Implementation>([
    [echo.nsid, implement(echo, handler)],
  ]);
  const bytes = new TextEncoder().encode(
    request.body ?? JSON.stringify({ text: "hi" }),
  );
  const answer = await serve(
    routes,
    {
      method: request.method ?? "POST",
      path: request.path ?? `/xrpc/${echo.nsid}`,
      headers: new Headers(request.headers),
      body: async (limit) => (bytes.length > limit ? undefined : bytes),
    },
    send,
  );
  return { ...answer, json: JSON.parse(new TextDecoder().decode(answer.body)) };
}

const ok = async (_cx: Context, input: { text: string }) => input;

test("answers a method's output, echoing the request id", async () => {
  const answer = await call(ok, { headers: { "x-request-id": REQUEST_ID } });
  assert.equal(answer.status, 200);
  assert.deepEqual(answer.json, { text: "hi" });
  assert.deepEqual(answer.headers, [
    ["content-type", "application/json"],
    ["x-request-id", REQUEST_ID],
  ]);
});

test("routes only POST /xrpc/<nsid> to the methods it serves", async () => {
  assert.deepEqual(
    [
      await call(ok, { path: "/" }),
      await call(ok, { method: "GET" }),
      await call(ok, { path: "/xrpc/org.example.test.other" }),
    ].map((answer) => [answer.status, answer.json]),
    [
      [404, { error: "NotFound" }],
      [404, { error: "NotFound" }],
      [404, { error: "UnknownOperation" }],
    ],
  );
});

test("answers a malformed request as InvalidRequest", async () => {
  const answers = [
    await call(ok, { headers: { "x-request-id": "not-a-uuid" } }),
    await call(ok, { headers: { "x-timeout-ms": "-1" } }),
    await call(ok, { body: "{" }),
    await call(ok, { body: JSON.stringify({ text: 1 }) }),
    await call(ok, {
      body: JSON.stringify({ text: "x".repeat(4 * 1024 * 1024) }),
    }),
  ];
  assert.deepEqual(
    answers.map((answer) => [
      answer.status,
      (answer.json as { error: string }).error,
    ]),
    [
      [400, "InvalidRequest"],
      [400, "InvalidRequest"],
      [400, "InvalidRequest"],
      [400, "InvalidRequest"],
      [413, "InvalidRequest"],
    ],
  );
  assert.equal(
    (answers[3] as { json: { message: string } }).json.message,
    "text must be a string",
  );
});

test("answers a method's error in the envelope a Rust client decodes", async () => {
  const empty = await call(async () => {
    throw echo.fail("Empty", undefined, "nothing to echo");
  });
  const tooLong = await call(async () => {
    throw echo.fail("TooLong", { max: 3 });
  });
  assert.deepEqual(
    [empty, tooLong].map((answer) => [answer.status, answer.json]),
    [
      [
        400,
        { error: "Empty", message: "nothing to echo", operationError: "Empty" },
      ],
      [
        400,
        {
          error: "TooLong",
          message: "TooLong",
          operationError: { TooLong: { max: 3 } },
        },
      ],
    ],
  );
});

test("answers a spent budget as DeadlineExceeded, before or during the handler", async () => {
  let ran = false;
  const spent = await call(
    async (_cx, input) => {
      ran = true;
      return input;
    },
    { headers: { "x-timeout-ms": "0" } },
  );
  const during = await call(
    async (cx) => {
      await new Promise((resolve) =>
        cx.signal.addEventListener("abort", resolve),
      );
      throw cx.signal.reason;
    },
    { headers: { "x-timeout-ms": "5" } },
  );
  assert.equal(ran, false);
  for (const answer of [spent, during]) {
    assert.deepEqual(
      [answer.status, answer.json],
      [
        400,
        {
          error: "DeadlineExceeded",
          message: "request exceeded its time budget",
          operationError: { Context: "DeadlineExceeded" },
        },
      ],
    );
  }
});

test("hands a missing grant to the caller as MissingAuthority, through any wrapping", async () => {
  const refusal = new Refused({
    kind: "MissingAuthority",
    cartridge: "forges",
    permbind: "github",
  });
  const answer = await call(async () => {
    throw new Error("Request failed", {
      cause: new TypeError("fetch failed", { cause: refusal }),
    });
  });
  assert.deepEqual(
    [answer.status, answer.json],
    [
      400,
      {
        error: "MissingAuthority",
        message: refusal.message,
        operationError: {
          Context: {
            MissingAuthority: {
              request: null,
              cartridge: "forges",
              permbind: "github",
            },
          },
        },
      },
    ],
  );
});

test("fails the call on anything else a handler throws", async () => {
  const bug = new Error("bug");
  await assert.rejects(
    call(async () => {
      throw bug;
    }),
    bug,
  );
  // A refusal no grant lifts is a packaging bug, not an answer.
  await assert.rejects(
    call(async () => {
      throw new Refused({ kind: "Denied" });
    }),
    Refused,
  );
});

test("fetch sends the nodule's capability, never a caller-chosen one, and reads host refusals", async () => {
  const sent: [string, string, string | null][] = [];
  const answers: Response[] = [
    new Response(JSON.stringify({ error: "Denied", message: "no permbind" }), {
      status: 403,
    }),
    new Response(
      JSON.stringify({
        error: "MissingAuthority",
        operationError: {
          Context: {
            MissingAuthority: {
              cartridge: "forges",
              permbind: "github",
              request: "r1",
            },
          },
        },
      }),
      { status: 403 },
    ),
    new Response('{"message":"Resource not accessible"}', {
      status: 403,
      headers: { "x-gh": "1" },
    }),
  ];
  const send: Send = async (url, init) => {
    sent.push([init.method, url.href, init.headers.get("x-nodule-capability")]);
    return answers.shift() as Response;
  };
  const cx = Context.fromHeaders(
    new Headers({ "x-nodule-capability": "cap-1" }),
    send,
  );
  const forged = { headers: { "x-nodule-capability": "cap-forged" } };

  await assert.rejects(
    cx.fetch("https://api.github.com/a", forged),
    (error: Refused) => {
      assert.deepEqual(error.refusal, { kind: "Denied" });
      assert.equal(error.message, "no permbind");
      return true;
    },
  );
  await assert.rejects(
    cx.fetch("https://api.github.com/b"),
    (error: Refused) => {
      assert.deepEqual(error.refusal, {
        kind: "MissingAuthority",
        cartridge: "forges",
        permbind: "github",
        request: "r1",
      });
      return true;
    },
  );
  const upstream = await cx.fetch("https://api.github.com/c", {
    method: "head",
  });
  assert.equal(upstream.status, 403);
  assert.equal(upstream.headers.get("x-gh"), "1");
  assert.equal(await upstream.text(), '{"message":"Resource not accessible"}');
  assert.deepEqual(sent, [
    ["GET", "https://api.github.com/a", "cap-1"],
    ["GET", "https://api.github.com/b", "cap-1"],
    ["HEAD", "https://api.github.com/c", "cap-1"],
  ]);
});

test("fetch refuses what the egress does not carry", async () => {
  const cx = Context.fromHeaders(new Headers(), () =>
    assert.fail("unexpected send"),
  );
  await assert.rejects(cx.fetch("ftp://example.com/"), TypeError);
  await assert.rejects(cx.fetch("https://user:pass@example.com/"), TypeError);
  await assert.rejects(
    cx.fetch("https://example.com/", { method: "POST" }),
    TypeError,
  );
  await assert.rejects(
    cx.fetch("https://example.com/", { body: "x" }),
    TypeError,
  );
});

test("fetch aborts with the request's budget", async () => {
  let signal: AbortSignal | undefined;
  const cx = Context.fromHeaders(
    new Headers({ "x-timeout-ms": "5" }),
    (_url, init) => {
      signal = init.signal;
      return new Promise((_, reject) =>
        init.signal.addEventListener("abort", () => reject(init.signal.reason)),
      );
    },
  );
  await assert.rejects(cx.fetch("https://example.com/"), {
    name: "TimeoutError",
  });
  assert.equal(signal?.aborted, true);
});

test("read helpers name the wrong path", () => {
  assert.throws(
    () => read.integer(0, "n", 1, 2),
    new InvalidInput("n must be an integer from 1 to 2"),
  );
  assert.throws(() => read.string("A", "s", /^[a-z]$/), InvalidInput);
  assert.equal(
    read.optional(null, (value) => read.string(value, "s")),
    undefined,
  );
  assert.deepEqual(OperationError.context("DeadlineExceeded").operationError, {
    Context: "DeadlineExceeded",
  });
});
