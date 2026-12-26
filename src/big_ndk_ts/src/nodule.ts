import { Context, type Send } from "./context.ts";
import {
  type ErrorDetails,
  InvalidInput,
  type Operation,
  OperationError,
} from "./operation.ts";
import { Refused } from "./refusal.ts";

/** One method a nodule serves: an operation and the handler that answers it. */
export interface Implementation {
  readonly nsid: string;
  run(cx: Context, body: unknown): Promise<unknown>;
}

/** Pairs an operation with its handler, as `impl Handler<M>` does in the Rust kit. */
export function implement<I, O, E extends ErrorDetails>(
  operation: Operation<I, O, E>,
  handler: (cx: Context, input: I) => Promise<O>,
): Implementation {
  return {
    nsid: operation.nsid,
    run: (cx, body) => handler(cx, operation.input(body)),
  };
}

/** An incoming XRPC request, independent of `wasi:http`. The body is read only once routed. */
export interface Incoming {
  method: string;
  path: string;
  headers: Headers;
  body(limit: number): Promise<Uint8Array | undefined>;
}

/** The answer to an {@link Incoming}: a status, headers and a JSON body. */
export interface Answer {
  status: number;
  headers: [string, string][];
  body: Uint8Array;
}

/**
 * The largest request body the kit reads. The host's dispatch caps nodule bodies at 64 MiB; a
 * JSON input to a method is orders of magnitude smaller, and a guest should not buffer that much.
 */
const MAX_INPUT_BYTES = 4 * 1024 * 1024;

/**
 * Serves one request as XRPC: `POST /xrpc/<nsid>` with a JSON body, answered in the envelope the
 * host's router uses. Any other path is `404 NotFound`, an NSID the nodule does not serve is
 * `404 UnknownOperation`, a malformed header, body or input is `400 InvalidRequest`, and a body
 * over {@link MAX_INPUT_BYTES} is `413 InvalidRequest`.
 *
 * A handler's {@link OperationError} is answered as the method's error (`400`, under
 * `operationError`). So are the two `ContextError`s a handler does not raise itself: the
 * request's budget running out (`DeadlineExceeded`, also answered before the handler when the
 * budget arrived spent), and a host refusal of an outgoing call whose permbind is declared but
 * not granted (`MissingAuthority`, handed to the caller unchanged as the Rust kit's `?` does).
 * Anything else a handler throws is a bug and is rethrown, which fails the component call.
 */
export async function serve(
  routes: ReadonlyMap<string, Implementation>,
  incoming: Incoming,
  send: Send,
): Promise<Answer> {
  const nsid = incoming.path.startsWith("/xrpc/")
    ? incoming.path.slice("/xrpc/".length).split("?", 1)[0]
    : undefined;
  if (nsid === undefined || incoming.method !== "POST") {
    return error(404, "NotFound");
  }
  let cx: Context;
  try {
    cx = Context.fromHeaders(incoming.headers, send);
  } catch (cause) {
    return error(400, "InvalidRequest", (cause as Error).message);
  }
  const answer = await route(routes.get(nsid), cx, incoming);
  if (cx.requestId !== undefined) {
    answer.headers.push(["x-request-id", cx.requestId]);
  }
  return answer;
}

async function route(
  implementation: Implementation | undefined,
  cx: Context,
  incoming: Incoming,
): Promise<Answer> {
  if (!implementation) {
    return error(404, "UnknownOperation");
  }
  const bytes = await incoming.body(MAX_INPUT_BYTES);
  if (bytes === undefined) {
    return error(
      413,
      "InvalidRequest",
      `a method input is at most ${MAX_INPUT_BYTES} bytes`,
    );
  }
  let body: unknown;
  try {
    body = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
  } catch (cause) {
    return error(
      400,
      "InvalidRequest",
      `invalid JSON body: ${(cause as Error).message}`,
    );
  }
  if (cx.expired) {
    return domainError(deadlineExceeded());
  }
  try {
    return json(200, await implementation.run(cx, body));
  } catch (cause) {
    if (cause instanceof InvalidInput) {
      return error(400, "InvalidRequest", cause.message);
    }
    if (cause instanceof OperationError) {
      return domainError(cause);
    }
    const refused = Refused.find(cause);
    if (refused?.refusal.kind === "MissingAuthority") {
      const { kind: _, ...missing } = refused.refusal;
      return domainError(
        OperationError.context(
          "MissingAuthority",
          { request: null, ...missing },
          refused.message,
        ),
      );
    }
    if (cx.signal.aborted) {
      return domainError(deadlineExceeded());
    }
    throw cause;
  }
}

function deadlineExceeded(): OperationError {
  return OperationError.context(
    "DeadlineExceeded",
    undefined,
    "request exceeded its time budget",
  );
}

function domainError(cause: OperationError): Answer {
  return json(400, {
    error: cause.error,
    message: cause.message,
    operationError: cause.operationError,
  });
}

function error(status: number, name: string, message?: string): Answer {
  return json(
    status,
    message === undefined ? { error: name } : { error: name, message },
  );
}

function json(status: number, value: unknown): Answer {
  return {
    status,
    headers: [["content-type", "application/json"]],
    body: new TextEncoder().encode(JSON.stringify(value)),
  };
}
