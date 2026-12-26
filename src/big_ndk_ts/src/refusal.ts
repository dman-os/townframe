/**
 * Why the host refused a call before it reached anyone: the shared refusal of nodules' egress and
 * dispatch (`big_nodule_exec::egress`), which a guest must never mistake for an answer from the
 * destination.
 *
 * - `MissingAuthority`: a permbind of `cartridge` covers the call but nobody has granted it yet.
 *   `request` is the pending grant request's id, when one was filed. Granting can lift it.
 * - `Denied`: no permbind covers the call (an undeclared host, a destination the host never
 *   reaches). No grant can lift it: for a cartridge's own `#net` it is a packaging bug.
 * - `LocalOnly`: the method is only served to the node's own callers.
 */
export type Refusal =
  | {
      kind: "MissingAuthority";
      cartridge: string;
      permbind: string;
      request?: string;
    }
  | { kind: "Denied" }
  | { kind: "LocalOnly" };

/**
 * The rejection `Context.fetch` gives for a host refusal. It is a rejection and never a `Response`,
 * so a provider library that parses responses (and would read a 403 as the forge's own) never
 * sees it; a library that wraps fetch rejections keeps it as a `cause`, which
 * {@link Refused.find} follows.
 */
export class Refused extends Error {
  override name = "Refused";
  readonly refusal: Refusal;

  constructor(refusal: Refusal, message?: string) {
    super(message ?? `the host refused the call (${refusal.kind})`);
    this.refusal = refusal;
  }

  /** The refusal an error is or wraps (through `cause`), if any. */
  static find(error: unknown): Refused | undefined {
    const seen = new Set<unknown>();
    let current = error;
    while (current instanceof Error && !seen.has(current)) {
      if (current instanceof Refused) {
        return current;
      }
      seen.add(current);
      current = current.cause;
    }
    return undefined;
  }

  /**
   * Reads a refusal from an answer of the host's egress: a `403` whose JSON body is the XRPC
   * envelope the egress writes (`{ error: "Denied" | "LocalOnly" }`, or `MissingAuthority` with
   * the `ContextError` under `operationError`). `undefined` for any other answer.
   *
   * The refusal travels in band: an upstream that answers this exact envelope is read as the
   * host's. Until the host marks its own answers in a way no upstream can forge, this is the
   * same decoding nodules' Rust `Cx::fetch` does.
   */
  static fromEgress(status: number, body: unknown): Refused | undefined {
    if (status !== 403 || typeof body !== "object" || body === null) {
      return undefined;
    }
    const envelope = body as {
      error?: unknown;
      message?: unknown;
      operationError?: unknown;
    };
    const message =
      typeof envelope.message === "string" ? envelope.message : undefined;
    switch (envelope.error) {
      case "Denied":
        return new Refused({ kind: "Denied" }, message);
      case "LocalOnly":
        return new Refused({ kind: "LocalOnly" }, message);
      case "MissingAuthority": {
        const missing = (
          envelope.operationError as
            | { Context?: { MissingAuthority?: Record<string, unknown> } }
            | undefined
        )?.Context?.MissingAuthority;
        if (
          typeof missing?.cartridge !== "string" ||
          typeof missing.permbind !== "string" ||
          !(
            missing.request === undefined ||
            missing.request === null ||
            typeof missing.request === "string"
          )
        ) {
          return undefined;
        }
        return new Refused(
          {
            kind: "MissingAuthority",
            cartridge: missing.cartridge,
            permbind: missing.permbind,
            ...(typeof missing.request === "string"
              ? { request: missing.request }
              : {}),
          },
          message,
        );
      }
      default:
        return undefined;
    }
  }
}
