/**
 * A method's contract, shared by the nodule that serves it and (later) the clients that call it:
 * its NSID, how its input is read from untrusted JSON, and the names and details of its errors.
 * Lexicon codegen will write these; until then they are written by hand next to the types.
 *
 * The kit serves procedures with a JSON body only, as the Rust `big_ndk` does.
 */
export interface Operation<I, O, E extends ErrorDetails> {
  readonly nsid: string;
  readonly kind: "procedure";
  /** Reads the input from the request's parsed JSON; throws {@link InvalidInput} when it is not one. */
  readonly input: (value: unknown) => I;
  /**
   * The method's own error `name`, to throw from its handler. The details type of each name is
   * the method's `E`; a name whose details are `undefined` takes none.
   */
  fail<N extends keyof E & string>(
    name: N,
    ...rest: E[N] extends undefined
      ? [details?: undefined, message?: string]
      : [details: E[N], message?: string]
  ): OperationError;
  /** Type-only: the output the method answers with. */
  readonly output?: O;
}

/**
 * The errors of a method, by name, with the details each carries (`undefined` for none): an
 * interface such as `{ NotFound: undefined; Moved: { head: string } }`.
 */
export type ErrorDetails = object;

export function defineOperation<
  I,
  O,
  E extends ErrorDetails = Record<never, never>,
>(spec: { nsid: string; input: (value: unknown) => I }): Operation<I, O, E> {
  return {
    nsid: spec.nsid,
    kind: "procedure",
    input: spec.input,
    fail(name, ...rest) {
      const [details, message] = rest as [unknown, string | undefined];
      return new OperationError(name, details, message);
    },
  };
}

/**
 * A method's own error, as its handler throws it. On the wire it is the XRPC error envelope every
 * hop uses: `400` with `{ error: name, message, operationError }`, where `operationError` is the
 * externally tagged enum serde writes for a Rust method error (`"Name"` with no details,
 * `{ "Name": details }` with some), so a Rust client decodes it as its own error type.
 */
export class OperationError extends Error {
  override name = "OperationError";
  readonly error: string;
  readonly details: unknown;

  constructor(error: string, details?: unknown, message?: string) {
    super(message ?? error);
    this.error = error;
    this.details = details;
  }

  /** The common `ContextError` every method error wraps under `Context`, named by the inner variant. */
  static context(
    error: string,
    details?: unknown,
    message?: string,
  ): OperationError {
    const inner = details === undefined ? error : { [error]: details };
    return new ContextOperationError(error, inner, message);
  }

  get operationError(): unknown {
    return this.details === undefined
      ? this.error
      : { [this.error]: this.details };
  }
}

class ContextOperationError extends OperationError {
  readonly #inner: unknown;

  constructor(error: string, inner: unknown, message?: string) {
    super(error, undefined, message);
    this.#inner = inner;
  }

  override get operationError(): unknown {
    return { Context: this.#inner };
  }
}

/** The input is not what the method takes: answered as `400 InvalidRequest`. */
export class InvalidInput extends Error {
  override name = "InvalidInput";
}

/**
 * Small readers for hand-written input parsers: each returns the value typed, or throws
 * {@link InvalidInput} naming the `path` that was wrong.
 */
export const read = {
  object(value: unknown, path: string): Record<string, unknown> {
    if (typeof value !== "object" || value === null || Array.isArray(value)) {
      throw new InvalidInput(`${path} must be an object`);
    }
    return value as Record<string, unknown>;
  },
  string(value: unknown, path: string, pattern?: RegExp): string {
    if (typeof value !== "string" || (pattern && !pattern.test(value))) {
      throw new InvalidInput(
        pattern
          ? `${path} must be a string matching ${pattern}`
          : `${path} must be a string`,
      );
    }
    return value;
  },
  integer(value: unknown, path: string, min: number, max: number): number {
    if (
      !Number.isSafeInteger(value) ||
      (value as number) < min ||
      (value as number) > max
    ) {
      throw new InvalidInput(
        `${path} must be an integer from ${min} to ${max}`,
      );
    }
    return value as number;
  },
  optional<T>(value: unknown, readValue: (value: unknown) => T): T | undefined {
    return value === undefined || value === null ? undefined : readValue(value);
  },
};
