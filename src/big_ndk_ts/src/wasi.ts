// The component edge of the kit: serves `wasi:http/handler` and sends through `wasi:http/client`,
// with the WinterTC-shaped globals installed once per instance. Everything above it (routing,
// `Context`, operations) is plain TypeScript that runs and is tested under Node as well.

import client from "wasi:http/client@0.3.0";
import type {
  Fields,
  Request,
  Response as WasiResponse,
} from "wasi:http/types@0.3.0";
import types from "wasi:http/types@0.3.0";
import type { Send } from "./context.ts";
import { timers } from "./install.ts";
import { type Implementation, serve } from "./nodule.ts";
import { Response } from "./web.ts";

const encoder = new TextEncoder();
const decoder = new TextDecoder();

/**
 * The largest answer `fetch` reads from an upstream; a larger one rejects. Forge API pages are well
 * under a megabyte; the bound keeps one runaway answer from growing the instance's memory.
 */
const MAX_RESPONSE_BYTES = 16 * 1024 * 1024;

/**
 * The `wasi:http/handler` export of a nodule serving `implementations` as XRPC: the entry module
 * exports it as `handler`.
 *
 * ```ts
 * export const handler = defineNodule([implement(getThing, async (cx, input) => ...)]);
 * ```
 */
export function defineNodule(implementations: Implementation[]): {
  handle(request: Request): Promise<WasiResponse>;
} {
  const routes = new Map<string, Implementation>();
  for (const implementation of implementations) {
    if (routes.has(implementation.nsid)) {
      throw new Error(`${implementation.nsid} is implemented twice`);
    }
    routes.set(implementation.nsid, implementation);
  }
  let inFlight = 0;
  return {
    async handle(request) {
      inFlight++;
      let unread: Request | undefined = request;
      try {
        const fields = request.getHeaders();
        const headers = new Headers(
          fields
            .copyAll()
            .map(([name, value]): [string, string] => [
              name,
              decoder.decode(value),
            ]),
        );
        fields[Symbol.dispose]();
        const method = request.getMethod();
        const answer = await serve(
          routes,
          {
            method:
              method.tag === "other"
                ? (method.val as string)
                : method.tag.toUpperCase(),
            path: request.getPathWithQuery() ?? "/",
            headers,
            body(limit) {
              const consumed = unread as Request;
              unread = undefined;
              return readRequestBody(consumed, limit);
            },
          },
          send,
        );
        const [response, transmitted] = types.Response.new(
          headerFields(answer.headers),
          [answer.body],
          resolvedFuture(wit.Future.RESULT_OPTION_OTHER_ERROR_CODE),
        );
        response.setStatusCode(answer.status);
        transmitted.drop();
        return response;
      } catch (cause) {
        // A bug in the nodule: fail the call instead of answering for it.
        throw { tag: "internal-error", val: describe(cause) };
      } finally {
        unread?.[Symbol.dispose]();
        // A nodule has no work outside its requests: a timer still armed once none is in flight
        // has nobody left to fire for, and its pending `wait-for` would keep the task alive.
        if (--inFlight === 0) {
          timers.cancelAll();
        }
      }
    },
  };
}

/**
 * Sends one request through `wasi:http/client`, which the host's egress serves: it admits the
 * request by the nodule's `#net` permbinds, attaches any credential it holds for the destination,
 * or refuses. Resolves once the whole answer is read (at most {@link MAX_RESPONSE_BYTES}); rejects
 * with a `TypeError` for a transport failure, and with the signal's reason when it aborts, which
 * cancels the request or the body read in flight.
 */
const send: Send = async (url, init) => {
  const [request, transmitted] = types.Request.new(
    headerFields(init.headers),
    undefined,
    resolvedFuture(wit.Future.RESULT_OPTION_OTHER_ERROR_CODE),
    undefined,
  );
  try {
    request.setMethod({ tag: init.method.toLowerCase() });
    request.setScheme({ tag: url.protocol === "https:" ? "HTTPS" : "HTTP" });
    request.setAuthority(url.host);
    request.setPathWithQuery(url.pathname + url.search);
    const pending = client.send(request);
    let response: WasiResponse;
    try {
      response = await untilAborted(
        pending,
        init.signal,
        () => pending.cancel?.(),
        (late) => late[Symbol.dispose](),
      );
    } catch (cause) {
      throw init.signal.aborted && cause === init.signal.reason
        ? cause
        : transportError(cause);
    }
    return (await readResponse(
      response,
      init,
    )) as unknown as globalThis.Response;
  } finally {
    // The transmission future owns the request's I/O on the host's side: dropping it before the
    // answer is drained truncates the body at its first frame (Wasmtime 49).
    transmitted.drop();
  }
};

async function readResponse(
  response: WasiResponse,
  init: { method: string; signal: AbortSignal },
) {
  const status = response.getStatusCode();
  const fields = response.getHeaders();
  const headers = new Headers(
    fields
      .copyAll()
      .map(([name, value]): [string, string] => [name, decoder.decode(value)]),
  );
  fields[Symbol.dispose]();
  const bytes = await readBody(
    (done) => types.Response.consumeBody(response, done),
    MAX_RESPONSE_BYTES,
    init.signal,
    { tag: "HTTP-response-body-size", val: BigInt(MAX_RESPONSE_BYTES) },
  );
  if (bytes === undefined) {
    throw new TypeError(
      `fetch failed: the answer is over ${MAX_RESPONSE_BYTES} bytes`,
    );
  }
  const length = headers.get("content-length");
  if (
    length !== null &&
    init.method !== "HEAD" &&
    status !== 204 &&
    status !== 304 &&
    Number(length) !== bytes.length
  ) {
    throw new TypeError(
      `fetch failed: the answer ended after ${bytes.length} of ${length} bytes`,
    );
  }
  return new Response(bytes, { status, headers });
}

function readRequestBody(
  request: Request,
  limit: number,
): Promise<Uint8Array | undefined> {
  return readBody(
    (done) => types.Request.consumeBody(request, done),
    limit,
    undefined,
    {
      tag: "HTTP-request-body-size",
      val: BigInt(limit),
    },
  );
}

/**
 * Reads a body to its end and then its trailers, or `undefined` once it passes `limit` bytes.
 * `consume` is the message's `consume-body`, handed the completion future through which the host
 * learns how the read went: `ok` once it was all read, `tooLarge` when the rest was refused, and
 * `internal-error` when the read failed or `signal` aborted it. The future is written on every
 * path, because dropping it unwritten traps the instance.
 */
async function readBody(
  consume: (
    done: WitFutureReadable<WitResult<void, WasiErrorCode>>,
  ) => [
    WitStreamReadable,
    WitFutureReadable<WitResult<Fields | undefined, WasiErrorCode>>,
  ],
  limit: number,
  signal: AbortSignal | undefined,
  tooLarge: WasiErrorCode,
): Promise<Uint8Array | undefined> {
  const done = wit.Future<WitResult<void, WasiErrorCode>>(
    wit.Future.RESULT_VOID_ERROR_CODE,
  );
  const [body, trailers] = consume(done.readable);
  let bytes: Uint8Array | undefined;
  try {
    bytes = await readStream(body, limit, signal);
  } catch (cause) {
    body.drop();
    trailers.drop();
    await done.writable.write({
      tag: "err",
      val: { tag: "internal-error", val: "the body was not read to its end" },
    });
    throw cause;
  }
  body.drop();
  if (bytes === undefined) {
    trailers.drop();
    await done.writable.write({ tag: "err", val: tooLarge });
    return undefined;
  }
  await done.writable.write({ tag: "ok" });
  const end = await trailers.read();
  if (end.tag === "err") {
    throw transportError(end.val);
  }
  end.val?.[Symbol.dispose]();
  return bytes;
}

/** Reads a byte stream to its end, or `undefined` once it passes `limit` bytes. */
async function readStream(
  stream: WitStreamReadable,
  limit: number,
  signal: AbortSignal | undefined,
): Promise<Uint8Array | undefined> {
  const chunks: Uint8Array[] = [];
  let length = 0;
  for (;;) {
    const next = stream.next();
    const step = signal
      ? await untilAborted(
          next,
          signal,
          () => stream.cancelRead(),
          () => {},
        )
      : await next;
    if (step.done) {
      break;
    }
    length += step.value.length;
    if (length > limit) {
      return undefined;
    }
    chunks.push(step.value);
  }
  const bytes = new Uint8Array(length);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.length;
  }
  return bytes;
}

/**
 * Settles as `pending` does, unless `signal` aborts first: then it cancels the pending import,
 * waits for it to settle (a cancelled import still delivers what it had finished, which `discard`
 * releases), and rejects with the signal's reason.
 */
async function untilAborted<T>(
  pending: Promise<T>,
  signal: AbortSignal,
  cancel: () => void,
  discard: (late: T) => void,
): Promise<T> {
  let settled = false;
  const tracked = pending.finally(() => {
    settled = true;
  });
  let onAbort = () => {};
  const aborted = new Promise<never>((_, reject) => {
    onAbort = () => reject(signal.reason);
    if (signal.aborted) {
      onAbort();
    }
  });
  signal.addEventListener("abort", onAbort, { once: true });
  try {
    return await Promise.race([tracked, aborted]);
  } catch (cause) {
    if (signal.aborted && cause === signal.reason) {
      if (!settled) {
        cancel();
      }
      const [late] = await Promise.allSettled([tracked]);
      if (late.status === "fulfilled") {
        discard(late.value);
      }
    }
    throw cause;
  } finally {
    signal.removeEventListener("abort", onAbort);
  }
}

/** A `wasi:http` `error-code` as the `TypeError` a failed `fetch` rejects with. */
function transportError(code: unknown): TypeError {
  const tag = (code as WasiErrorCode | undefined)?.tag;
  if (typeof tag !== "string") {
    throw code;
  }
  const cause = Object.assign(new Error(`wasi:http error ${tag}`), {
    code: tag,
    details: (code as WasiErrorCode).val,
  });
  return new TypeError(`fetch failed: ${tag}`, { cause });
}

function headerFields(headers: Iterable<[string, string]>): Fields {
  return types.Fields.fromList(
    Array.from(headers, ([name, value]) => [name, encoder.encode(value)]),
  );
}

function resolvedFuture<T>(type: number): WitFutureReadable<T> {
  return wit.Future.from({ tag: "ok" } as T, type).readable;
}

/** A failure as the `internal-error` text the host logs: QuickJS's `stack` has only the frames. */
function describe(cause: unknown): string {
  if (!(cause instanceof Error)) {
    return JSON.stringify(cause);
  }
  let text = `${cause.name}: ${cause.message}\n${cause.stack ?? ""}`;
  const seen = new Set<unknown>([cause]);
  for (
    let inner = cause.cause;
    inner !== undefined && !seen.has(inner);
    inner = (inner as Error).cause
  ) {
    seen.add(inner);
    text += `\ncaused by ${inner instanceof Error ? `${inner.name}: ${inner.message}` : JSON.stringify(inner)}`;
    if (!(inner instanceof Error)) {
      break;
    }
  }
  return text;
}
