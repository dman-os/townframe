// The WinterTC-shaped globals a QuickJS guest lacks, built only on the world's WIT imports:
// `Headers`, `Response` (over a body already read), `AbortController`/`AbortSignal` (with
// `timeout` and `any`), `setTimeout` and `clearTimeout`. UTF-8 `TextEncoder`/`TextDecoder` are in
// `encoding.ts` and `URL`/`URLSearchParams` come from whatwg-url, both installed by `install.ts`;
// QuickJS has `DOMException`, `queueMicrotask` and `Date.now` (over `wasi:clocks/system-clock`)
// itself, and no `console`.
// None of them grants any authority: the network is only reachable through `Context.fetch`,
// which the kit hands each request, never through a global `fetch`.
//
// Each class here implements the subset of its WHATWG interface that libraries in our guests call,
// with the standard semantics for that subset. What is left out is left out loudly: a missing
// method is a `TypeError` at the call site, not a silent no-op.

/** A monotonic clock in nanoseconds with an asynchronous wait, as `wasi:clocks/monotonic-clock`. */
export interface Clock {
  now(): bigint;
  waitFor(nanoseconds: bigint): Promise<void> & { cancel?: () => void };
}

const TOKEN = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;

function headerName(name: string): string {
  if (!TOKEN.test(name)) {
    throw new TypeError(`invalid header name ${JSON.stringify(name)}`);
  }
  return name.toLowerCase();
}

function headerValue(value: string): string {
  const normalized = String(value).replace(/^[\t\n\r ]+|[\t\n\r ]+$/g, "");
  if (/[\0\r\n]/.test(normalized)) {
    throw new TypeError("invalid header value");
  }
  return normalized;
}

export type HeadersInit =
  | Headers
  | Iterable<readonly [string, string]>
  | Record<string, string>;

/**
 * WHATWG `Headers`: case-insensitive names, values combined with `, ` (except `set-cookie`, which
 * `getSetCookie` keeps apart), and iteration sorted by lower-cased name.
 */
export class Headers {
  readonly #fields = new Map<string, string[]>();

  constructor(init?: HeadersInit) {
    if (init === undefined || init === null) {
      return;
    }
    if (init instanceof Headers) {
      for (const [name, values] of init.#fields) {
        this.#fields.set(name, [...values]);
      }
    } else if (Symbol.iterator in Object(init)) {
      for (const pair of init as Iterable<readonly [string, string]>) {
        if (pair.length !== 2) {
          throw new TypeError("a header init pair must have two items");
        }
        this.append(pair[0], pair[1]);
      }
    } else {
      for (const [name, value] of Object.entries(
        init as Record<string, string>,
      )) {
        this.append(name, value);
      }
    }
  }

  append(name: string, value: string): void {
    const key = headerName(name);
    const values = this.#fields.get(key);
    if (values) {
      values.push(headerValue(value));
    } else {
      this.#fields.set(key, [headerValue(value)]);
    }
  }

  set(name: string, value: string): void {
    this.#fields.set(headerName(name), [headerValue(value)]);
  }

  delete(name: string): void {
    this.#fields.delete(headerName(name));
  }

  get(name: string): string | null {
    return this.#fields.get(headerName(name))?.join(", ") ?? null;
  }

  getSetCookie(): string[] {
    return [...(this.#fields.get("set-cookie") ?? [])];
  }

  has(name: string): boolean {
    return this.#fields.has(headerName(name));
  }

  forEach(
    callback: (value: string, name: string, headers: Headers) => void,
  ): void {
    for (const [name, value] of this) {
      callback(value, name, this);
    }
  }

  *entries(): IterableIterator<[string, string]> {
    for (const name of [...this.#fields.keys()].sort()) {
      const values = this.#fields.get(name) as string[];
      if (name === "set-cookie") {
        for (const value of values) {
          yield [name, value];
        }
      } else {
        yield [name, values.join(", ")];
      }
    }
  }

  *keys(): IterableIterator<string> {
    for (const [name] of this.entries()) {
      yield name;
    }
  }

  *values(): IterableIterator<string> {
    for (const [, value] of this.entries()) {
      yield value;
    }
  }

  [Symbol.iterator](): IterableIterator<[string, string]> {
    return this.entries();
  }
}

export interface ResponseInit {
  status?: number;
  statusText?: string;
  headers?: HeadersInit;
}

/**
 * WHATWG `Response` over a body the kit has already read in full: the kit's `fetch` buffers each
 * answer (up to a bound) before resolving, so `body` is `null` and the body is read with `text`,
 * `json`, `arrayBuffer` or `bytes`, once. It is always a `basic`, unredirected response, because
 * the kit's `fetch` never follows redirects.
 */
export class Response {
  readonly status: number;
  readonly statusText: string;
  readonly headers: Headers;
  readonly type = "basic";
  readonly url = "";
  readonly redirected = false;
  readonly body = null;
  #bytes: Uint8Array;
  #used = false;

  constructor(body?: Uint8Array | string | null, init: ResponseInit = {}) {
    const status = init.status ?? 200;
    if (!Number.isInteger(status) || status < 200 || status > 599) {
      throw new RangeError(`invalid response status ${status}`);
    }
    this.status = status;
    this.statusText = init.statusText ?? "";
    this.headers = new Headers(init.headers);
    this.#bytes =
      typeof body === "string"
        ? new TextEncoder().encode(body)
        : (body ?? new Uint8Array());
  }

  get ok(): boolean {
    return this.status >= 200 && this.status < 300;
  }

  get bodyUsed(): boolean {
    return this.#used;
  }

  async bytes(): Promise<Uint8Array> {
    if (this.#used) {
      throw new TypeError("the response body was already read");
    }
    this.#used = true;
    return this.#bytes;
  }

  async arrayBuffer(): Promise<ArrayBuffer> {
    const bytes = await this.bytes();
    return bytes.buffer.slice(
      bytes.byteOffset,
      bytes.byteOffset + bytes.byteLength,
    ) as ArrayBuffer;
  }

  async text(): Promise<string> {
    return new TextDecoder().decode(await this.bytes());
  }

  async json(): Promise<unknown> {
    return JSON.parse(await this.text());
  }
}

/**
 * `setTimeout`/`clearTimeout` over the monotonic clock. A nodule has no life outside its
 * requests, so the kit calls {@link Timers.cancelAll} once no request is in flight: a timer still
 * pending then (such as the `AbortSignal.timeout` every `forges` request arms and never clears)
 * has nobody left to serve, and leaving its `wait-for` pending would keep the instance's task
 * alive after its reply.
 */
export class Timers {
  readonly #clock: Clock;
  readonly #pending = new Map<
    number,
    Promise<void> & { cancel?: () => void }
  >();
  #next = 1;

  constructor(clock: Clock) {
    this.#clock = clock;
  }

  get pending(): number {
    return this.#pending.size;
  }

  setTimeout = (
    callback: (...args: unknown[]) => void,
    ms?: number,
    ...args: unknown[]
  ): number => {
    const id = this.#next++;
    const millis = Math.max(0, Math.trunc(Number(ms) || 0));
    const wait = this.#clock.waitFor(BigInt(millis) * 1_000_000n);
    this.#pending.set(id, wait);
    wait.then(
      () => {
        if (this.#pending.delete(id)) {
          callback(...args);
        }
      },
      (error: unknown) => {
        // A cleared timer's wait rejects as cancelled; any other rejection is the clock failing.
        if (this.#pending.delete(id)) {
          throw error;
        }
      },
    );
    return id;
  };

  clearTimeout = (id: number | undefined): void => {
    if (id === undefined) {
      return;
    }
    const wait = this.#pending.get(id);
    if (wait) {
      this.#pending.delete(id);
      wait.cancel?.();
    }
  };

  cancelAll(): void {
    for (const id of [...this.#pending.keys()]) {
      this.clearTimeout(id);
    }
  }
}

type AbortListener = (event: { type: "abort"; target: AbortSignal }) => void;

let timers: Timers | undefined;

/**
 * WHATWG `AbortSignal`, with the `abort` event as listeners and `onabort`, `throwIfAborted`, and
 * the static `abort`, `timeout` and `any`. `timeout` needs the timers {@link installWeb} sets up.
 */
export class AbortSignal {
  #aborted = false;
  #reason: unknown;
  readonly #listeners: { listener: AbortListener; once: boolean }[] = [];
  onabort: AbortListener | null = null;

  /** Use `AbortController`, or one of the static constructors. */
  protected constructor() {}

  get aborted(): boolean {
    return this.#aborted;
  }

  get reason(): unknown {
    return this.#reason;
  }

  throwIfAborted(): void {
    if (this.#aborted) {
      throw this.#reason;
    }
  }

  addEventListener(
    type: string,
    listener: AbortListener,
    options?: boolean | { once?: boolean },
  ): void {
    if (
      type !== "abort" ||
      this.#listeners.some((entry) => entry.listener === listener)
    ) {
      return;
    }
    const once = typeof options === "object" && options.once === true;
    this.#listeners.push({ listener, once });
  }

  removeEventListener(type: string, listener: AbortListener): void {
    if (type !== "abort") {
      return;
    }
    const index = this.#listeners.findIndex(
      (entry) => entry.listener === listener,
    );
    if (index >= 0) {
      this.#listeners.splice(index, 1);
    }
  }

  /** @internal Called by `AbortController.abort` and the static constructors only. */
  static signalAbort(signal: AbortSignal, reason: unknown): void {
    if (signal.#aborted) {
      return;
    }
    signal.#aborted = true;
    signal.#reason =
      reason === undefined
        ? new DOMException("signal is aborted without reason", "AbortError")
        : reason;
    const event = { type: "abort" as const, target: signal };
    signal.onabort?.(event);
    const listeners = signal.#listeners.splice(0);
    for (const { listener } of listeners) {
      listener(event);
    }
  }

  static create(): AbortSignal {
    return new AbortSignal();
  }

  static abort(reason?: unknown): AbortSignal {
    const signal = new AbortSignal();
    AbortSignal.signalAbort(signal, reason);
    return signal;
  }

  static timeout(ms: number): AbortSignal {
    if (!timers) {
      throw new TypeError("AbortSignal.timeout needs the kit's timers");
    }
    const signal = new AbortSignal();
    timers.setTimeout(() => {
      AbortSignal.signalAbort(
        signal,
        new DOMException("signal timed out", "TimeoutError"),
      );
    }, ms);
    return signal;
  }

  static any(signals: Iterable<AbortSignal>): AbortSignal {
    const sources = [...signals];
    const signal = new AbortSignal();
    const aborted = sources.find((source) => source.aborted);
    if (aborted) {
      AbortSignal.signalAbort(signal, aborted.reason);
      return signal;
    }
    const follow = (event: { target: AbortSignal }) => {
      for (const source of sources) {
        source.removeEventListener("abort", follow);
      }
      AbortSignal.signalAbort(signal, event.target.reason);
    };
    for (const source of sources) {
      source.addEventListener("abort", follow);
    }
    return signal;
  }
}

export class AbortController {
  readonly signal = AbortSignal.create();

  abort(reason?: unknown): void {
    AbortSignal.signalAbort(this.signal, reason);
  }
}

/**
 * Puts the kit's `Headers`, `Response`, `AbortController`, `AbortSignal`, `setTimeout` and
 * `clearTimeout`, and the `others` given, on `globalThis` where the runtime has none, and returns
 * the timers so the kit can cancel the pending ones between requests.
 */
export function installWeb(
  clock: Clock,
  others: Record<string, unknown>,
): Timers {
  if (timers) {
    throw new Error("installWeb runs once per instance");
  }
  timers = new Timers(clock);
  const globals: Record<string, unknown> = {
    Headers,
    Response,
    AbortController,
    AbortSignal,
    setTimeout: timers.setTimeout,
    clearTimeout: timers.clearTimeout,
    ...others,
  };
  for (const [name, value] of Object.entries(globals)) {
    if (!(name in globalThis)) {
      Object.defineProperty(globalThis, name, {
        value,
        writable: true,
        configurable: true,
      });
    }
  }
  return timers;
}

/** Test hook: lets a native test run `AbortSignal.timeout` on a clock it controls. */
export function useTimers(value: Timers | undefined): void {
  timers = value;
}
