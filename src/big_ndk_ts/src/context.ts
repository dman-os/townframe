import { Refused } from "./refusal.ts";

/** What sends one outgoing request: the `wasi:http/client` edge in a component, a fixture in tests. */
export type Send = (url: URL, init: SendInit) => Promise<Response>;

export interface SendInit {
  method: string;
  headers: Headers;
  signal: AbortSignal;
}

/** The node's capability for this nodule, which the host's egress admits outgoing requests by. */
const NODULE_CAPABILITY_HEADER = "x-nodule-capability";
const REQUEST_ID_HEADER = "x-request-id";
const TIMEOUT_HEADER = "x-timeout-ms";
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/**
 * What a handler gets for one request: the request's id, a signal that aborts when its budget
 * (`x-timeout-ms`) runs out, and `fetch` through the host's egress. It carries none of the
 * request's capabilities as values: the nodule's own capability travels on `fetch` without the
 * handler seeing it, and the caller's is not exposed at all.
 */
export class Context {
  /** The `x-request-id` of the request, when the caller sent one. */
  readonly requestId: string | undefined;
  /** Aborts when the request's budget is spent; never, when the request carried none. */
  readonly signal: AbortSignal;
  /** Whether the request arrived with its budget already spent. */
  readonly expired: boolean;
  readonly #capability: string | undefined;
  readonly #send: Send;

  private constructor(fields: {
    requestId: string | undefined;
    signal: AbortSignal;
    expired: boolean;
    capability: string | undefined;
    send: Send;
  }) {
    this.requestId = fields.requestId;
    this.signal = fields.signal;
    this.expired = fields.expired;
    this.#capability = fields.capability;
    this.#send = fields.send;
  }

  /**
   * Reads the headers every XRPC hop carries. Throws a `TypeError` naming the malformed header,
   * which the kit answers as `400 InvalidRequest`.
   */
  static fromHeaders(headers: Headers, send: Send): Context {
    const requestId = headers.get(REQUEST_ID_HEADER) ?? undefined;
    if (requestId !== undefined && !UUID.test(requestId)) {
      throw new TypeError(`${REQUEST_ID_HEADER} must be a UUID`);
    }
    const timeout = headers.get(TIMEOUT_HEADER);
    if (timeout !== null && !/^\d+$/.test(timeout)) {
      throw new TypeError(`${TIMEOUT_HEADER} must be an unsigned integer`);
    }
    const budget = timeout === null ? undefined : Number(timeout);
    return new Context({
      requestId,
      signal:
        budget === undefined
          ? new AbortController().signal
          : AbortSignal.timeout(budget),
      expired: budget === 0,
      capability: headers.get(NODULE_CAPABILITY_HEADER) ?? undefined,
      send,
    });
  }

  /**
   * WHATWG `fetch` through the host's egress, for `GET` and `HEAD` with no body (request bodies
   * are not supported yet). The request is aborted by `init.signal` and by the request's own
   * budget. Redirects are never followed: a `3xx` is answered as it came.
   *
   * A host refusal (an undeclared or ungranted `#net` host) rejects with {@link Refused} instead
   * of answering, so the refusal cannot be read as the destination's own `403`.
   */
  fetch = async (
    input: string | URL,
    init: RequestInit = {},
  ): Promise<Response> => {
    const url = new URL(String(input));
    if (url.protocol !== "https:" && url.protocol !== "http:") {
      throw new TypeError(
        `fetch supports http and https URLs, not ${url.protocol}`,
      );
    }
    if (url.username || url.password) {
      throw new TypeError("fetch refuses credentials in the URL");
    }
    const method = (init.method ?? "GET").toUpperCase();
    if (init.body !== undefined && init.body !== null) {
      throw new TypeError("fetch request bodies are not supported yet");
    }
    if (method !== "GET" && method !== "HEAD") {
      throw new TypeError(`fetch supports GET and HEAD, not ${method}`);
    }
    const headers = new Headers(
      init.headers as ConstructorParameters<typeof Headers>[0],
    );
    headers.delete(NODULE_CAPABILITY_HEADER);
    if (this.#capability !== undefined) {
      headers.set(NODULE_CAPABILITY_HEADER, this.#capability);
    }
    const signal = init.signal
      ? AbortSignal.any([this.signal, init.signal])
      : this.signal;
    signal.throwIfAborted();
    const response = await this.#send(url, { method, headers, signal });
    if (response.status !== 403) {
      return response;
    }
    // Read the 403 to tell the host's refusal from the destination's own answer, then hand the
    // destination's answer on with the bytes already read.
    const bytes = new Uint8Array(await response.arrayBuffer());
    let body: unknown;
    try {
      body = JSON.parse(new TextDecoder().decode(bytes));
    } catch {
      body = undefined;
    }
    const refused = Refused.fromEgress(response.status, body);
    if (refused) {
      throw refused;
    }
    return new Response(bytes, {
      status: response.status,
      headers: response.headers,
    });
  };
}
