// The WIT imports of the `nodule` world and the `wit` global, as componentize-qjs presents them to
// JavaScript. Only the members the kit calls are declared: a result-returning function returns its
// `ok` payload and throws its `err` payload, a variant is `{ tag, val }`, an `option` is the value
// or `undefined`, an owned resource has `[Symbol.dispose]`, and a pending async import has an
// optional `cancel()` (absent when the call completed immediately).

interface WitPending<T> extends Promise<T> {
  cancel?: () => void;
}

interface WitFutureReadable<T> {
  read(): Promise<T>;
  drop(): void;
}

interface WitFutureWritable<T> {
  write(value: T): Promise<boolean>;
  drop(): void;
}

interface WitStreamReadable extends AsyncIterable<Uint8Array> {
  next(): Promise<IteratorResult<Uint8Array>>;
  /** Cancels the read in flight, which then settles with what it had read. */
  cancelRead(): void;
  drop(): void;
}

type WitResult<T, E> = { tag: "ok"; val?: T } | { tag: "err"; val: E };

/** `wasi:http/types.error-code`: a variant, most of whose cases carry no payload. */
interface WasiErrorCode {
  tag: string;
  val?: unknown;
}

declare const wit: {
  Future: {
    <T>(
      type: number,
    ): {
      readable: WitFutureReadable<T>;
      writable: WitFutureWritable<T>;
    };
    from<T>(value: T, type: number): { readable: WitFutureReadable<T> };
    RESULT_VOID_ERROR_CODE: number;
    RESULT_OPTION_OTHER_ERROR_CODE: number;
  };
};

// Optional nodule-kv world. Pass undefined for absent WIT options. The only
// supported set option is if-not-exists; the host rejects a non-empty TTL.
declare module "wasmcloud:keyvalue/store@0.2.0" {
  interface Bucket extends Disposable {
    get(key: string): WitPending<Uint8Array | undefined>;
    set(
      key: string,
      value: Uint8Array,
      options: { ttlMs: undefined; ifNotExists: boolean } | undefined,
    ): WitPending<void>;
    exists(key: string): WitPending<boolean>;
    delete(key: string): WitPending<void>;
    listKeys(
      prefix: string | undefined,
      cursor: string | undefined,
    ): WitPending<{ keys: string[]; cursor: string | undefined }>;
  }
  const store: { open(identifier: string): WitPending<Bucket> };
  export default store;
}

declare module "wasi:clocks/monotonic-clock@0.3.0" {
  const monotonicClock: {
    /** Nanoseconds since an arbitrary point. */
    now(): bigint;
    waitFor(nanoseconds: bigint): WitPending<void>;
  };
  export default monotonicClock;
}

declare module "wasi:http/types@0.3.0" {
  class Fields {
    static fromList(entries: [string, Uint8Array][]): Fields;
    copyAll(): [string, Uint8Array][];
    [Symbol.dispose](): void;
  }
  class Request {
    static new(
      headers: Fields,
      contents: AsyncIterable<Uint8Array> | Iterable<Uint8Array> | undefined,
      trailers: WitFutureReadable<WitResult<Fields | undefined, WasiErrorCode>>,
      options: undefined,
    ): [Request, WitFutureReadable<WitResult<void, WasiErrorCode>>];
    static consumeBody(
      request: Request,
      done: WitFutureReadable<WitResult<void, WasiErrorCode>>,
    ): [
      WitStreamReadable,
      WitFutureReadable<WitResult<Fields | undefined, WasiErrorCode>>,
    ];
    getMethod(): { tag: string; val?: string };
    setMethod(method: { tag: string; val?: string }): void;
    getPathWithQuery(): string | undefined;
    setPathWithQuery(pathWithQuery: string): void;
    setScheme(scheme: { tag: "HTTP" | "HTTPS" }): void;
    setAuthority(authority: string): void;
    getHeaders(): Fields;
    [Symbol.dispose](): void;
  }
  class Response {
    static new(
      headers: Fields,
      contents: Iterable<Uint8Array> | undefined,
      trailers: WitFutureReadable<WitResult<Fields | undefined, WasiErrorCode>>,
    ): [Response, WitFutureReadable<WitResult<void, WasiErrorCode>>];
    static consumeBody(
      response: Response,
      done: WitFutureReadable<WitResult<void, WasiErrorCode>>,
    ): [
      WitStreamReadable,
      WitFutureReadable<WitResult<Fields | undefined, WasiErrorCode>>,
    ];
    getStatusCode(): number;
    setStatusCode(status: number): void;
    getHeaders(): Fields;
    [Symbol.dispose](): void;
  }
  const types: {
    Fields: typeof Fields;
    Request: typeof Request;
    Response: typeof Response;
  };
  export default types;
  export type { Fields, Request, Response };
}

declare module "wasi:http/client@0.3.0" {
  import type { Request, Response } from "wasi:http/types@0.3.0";

  const client: {
    send(request: Request): WitPending<Response>;
  };
  export default client;
}

// The reference packages `install.ts` puts on `globalThis`, typed as the globals they implement.
declare module "whatwg-url" {
  export const URL: typeof globalThis.URL;
  export const URLSearchParams: typeof globalThis.URLSearchParams;
}
