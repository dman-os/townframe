// Throwaway provider/ABI probe, not a routable service or a Fetch implementation.
import "fast-text-encoding";
import { URL } from "whatwg-url";
import { github } from "forges/github";
import { createForges } from "forges/web";
import types from "wasi:http/types@0.3.0";
import client from "wasi:http/client@0.3.0";
import clock from "wasi:clocks/monotonic-clock@0.3.0";
import wall from "wasi:clocks/system-clock@0.3.0";

Date.now = () => {
  const { seconds, nanoseconds } = wall.now();
  return Number(seconds) * 1000 + Math.floor(nanoseconds / 1e6);
};
const enc = new TextEncoder();
const dec = new TextDecoder();
const { Request, Response, Fields } = types;
class Headers extends Map {
  constructor(input = {}) {
    super(Symbol.iterator in input ? input : Object.entries(input));
  }
  set(k, v) {
    return super.set(k.toLowerCase(), v);
  }
  get(k) {
    return super.get(k.toLowerCase()) ?? null;
  }
}
// Only the non-streaming, no-caller-signal path: forward the timeout to send().
Object.assign(globalThis, {
  URL,
  Headers,
  AbortSignal: { timeout: (ms) => ({ ms, aborted: false }) },
  clearTimeout(id) {
    if (id !== undefined) throw Error("unexpected timer");
  },
});
function done(type) {
  return wit.Future.from({ tag: "ok" }, type).readable;
}
function fields(headers) {
  return Fields.fromList(Array.from(headers, ([k, v]) => [k, enc.encode(v)]));
}
function reply(value) {
  const body = enc.encode(JSON.stringify(value));
  const [response, finished] = Response.new(
    fields([["content-type", "application/json"]]),
    [body],
    done(wit.Future.RESULT_OPTION_OTHER_ERROR_CODE),
  );
  finished.drop();
  return response;
}
async function send(url, init, trace, mode) {
  const target = new URL(url);
  if (
    target.origin !== "https://api.github.com" || target.username ||
    target.password ||
    !target.pathname.startsWith("/repos/dman-os/townframe/") ||
    (init.method ?? "GET") !== "GET" ||
    init.body || init.headers.has("authorization") ||
    init.headers.has("cookie") || trace.length >= 8
  ) {
    throw Error("outside probe");
  }
  const step = {
    path: target.pathname + target.search,
    start: Number(clock.now() / 1000000n),
  };
  trace.push(step);
  const [request, sent] = Request.new(
    fields(init.headers),
    undefined,
    done(wit.Future.RESULT_OPTION_OTHER_ERROR_CODE),
    undefined,
  );
  request.setMethod({ tag: "get" });
  const live = mode === "/live";
  request.setScheme({ tag: live ? "HTTPS" : "HTTP" });
  request.setAuthority(live ? target.host : `127.0.0.1:${FIXTURE_PORT}`);
  request.setPathWithQuery(live ? step.path : mode);
  // Wasmtime 49's transmission future owns the I/O task. Dropping it before
  // draining the response can silently truncate the stream at its first frame.
  if (mode === "/early-drop") sent.drop();
  try {
    return await receive(request, init, mode, step);
  } finally {
    if (mode !== "/early-drop") sent.drop();
  }
}
async function receive(request, init, mode, step) {
  const pending = client.send(request);
  const ms = mode === "/timeout" ? 25 : Math.min(8000, init.signal.ms);
  const alarm = clock.waitFor(BigInt(ms) * 1000000n);
  let first;
  try {
    first = await Promise.race([pending, alarm]);
  } finally {
    alarm.cancel?.();
    await Promise.allSettled([alarm]);
  }
  if (!first) {
    pending.cancel();
    const [settled] = await Promise.allSettled([pending]);
    if (settled.status === "fulfilled") settled.value[Symbol.dispose]();
    step.cancel = String(settled.reason);
    throw Object.assign(Error("first byte deadline"), { name: "TimeoutError" });
  }
  const status = first.getStatusCode();
  step.status = status;
  const raw = first.getHeaders();
  const headers = new Headers(
    raw.copyAll().map(([k, v]) => [k, dec.decode(v)]),
  );
  raw[Symbol.dispose]();
  const ack = wit.Future(wit.Future.RESULT_VOID_ERROR_CODE);
  const [stream, trailers] = Response.consumeBody(first, ack.readable);
  const chunks = [];
  let length = 0;
  for await (const chunk of stream) {
    length += chunk.length;
    if (length > 1024 * 1024) throw Error("response too large");
    chunks.push(chunk);
  }
  step.chunks = chunks.length;
  step.size = headers.get("content-length");
  await ack.writable.write({ tag: "ok" });
  const end = await trailers.read();
  if (end.tag !== "ok") throw Error(JSON.stringify(end));
  end.val?.[Symbol.dispose]();
  const bytes = new Uint8Array(length);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.length;
  }
  step.end = Number(clock.now() / 1000000n);
  step.bytes = length;
  if (
    step.size !== null && Number(step.size) !== length && mode !== "/early-drop"
  ) {
    throw Error("short response");
  }
  if (status >= 300 && status < 400) throw Error("redirect refused");
  return {
    status,
    ok: status >= 200 && status < 300,
    headers,
    text: () => Promise.resolve(dec.decode(bytes)),
  };
}
async function read(trace, mode) {
  const fetch = (url, init) => send(url, init, trace, mode);
  if (mode === "/split" || mode === "/early-drop") {
    const res = await fetch(
      "https://api.github.com/repos/dman-os/townframe/pulls/563",
      {
        headers: new Headers(),
        signal: { ms: 8000 },
      },
    );
    return (await res.text()).length;
  }
  const forges = createForges([github({ fetch })]);
  const { provider, thread } = forges.parseUrl(
    "https://github.com/dman-os/townframe/pull/563",
  );
  const api = provider.threads;
  const pr = await api.get(thread);
  const [commits, files] = await Promise.all([
    api.commits(thread, { perPage: 5 }).page(),
    api.files(thread, { perPage: 5 }).page(),
  ]);
  return {
    title: pr.title,
    head: pr.branches.head.sha,
    base: pr.branches.base.sha,
    commits: commits.items.map((c) => c.ref.sha),
    files: files.items.map((f) => f.path),
    patch: files.items[0].patch,
    next: files.cursor?.nextUrl,
    warnings: pr.warnings,
  };
}
export const handler = {
  async handle(request) {
    const mode = request.getPathWithQuery();
    request[Symbol.dispose]();
    const trace = [];
    try {
      const result = mode === "/hello" ? "hello" : await read(trace, mode);
      return reply({ result, trace });
    } catch (e) {
      if (mode === "/denied" || mode === "/timeout") {
        return reply({ error: e.name, trace });
      }
      const error = [
        String(e),
        e.stack,
        String(e.cause),
        e.cause?.stack,
        trace,
      ];
      throw { tag: "internal-error", val: JSON.stringify(error) };
    }
  },
};
