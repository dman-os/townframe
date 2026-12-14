# big_ndk_ts — the TypeScript nodule kit

A deliberately small TypeScript counterpart to the Rust [`big_ndk`](../big_ndk): what a nodule
written in TypeScript needs to serve XRPC methods from a sandboxed QuickJS component, and nothing
it does not. It is meant to grow into the full NDK/MDK once more than one JS cartridge needs it.

The guest runs inside the component sandbox: no JS-specific host engine, no Node compatibility,
no DOM bridge, no code in the host's realm. The host sees an ordinary `wasi:http` component.

## Layout

| Path | What it is |
|---|---|
| `src/index.ts` (`@townframe/big_ndk_ts`) | The portable core, with no `wasi:*` import: `defineOperation`, `implement`, `serve`, `Context`, `Refused`. Handlers are tested under Node against a fixture `Send`. |
| `src/wasi.ts` (`@townframe/big_ndk_ts/wasi`) | The component edge: `defineNodule` exports `wasi:http/handler` and sends through `wasi:http/client`. |
| `src/install.ts`, `src/encoding.ts`, `src/web.ts` | The web globals a QuickJS guest lacks (below), installed before any library module is evaluated. |
| `src/wit.d.ts` | Typings of the world's imports and of componentize-qjs's `wit` global, for what the kit calls. |
| `wit/world.wit` | The `townframe:big-ndk-ts/nodule` world. `wit/deps` is fetched from `wkg.lock` like every other crate's. |
| `componentize.mjs` | Turns a bundled nodule into a component, with the pinned runtime. |
| `runtime/` | How that runtime is built, and its pinned SHA-256 ([runtime/README.md](runtime/README.md)). |

## The world

```wit
world nodule {
  import wasi:clocks/monotonic-clock@0.3.0;
  import wasi:http/client@0.3.0;
  export wasi:http/handler@0.3.0;
}
```

It is the Rust nodule world plus the monotonic clock: a JavaScript guest has no timers of its
own, so the kit builds `setTimeout`, `AbortSignal.timeout` and the request deadline on
`wait-for`. The runtime's libc adds the WASI 0.3 `cli`, `system-clock`, `random` and `filesystem`
imports a Rust `wasm32-wasip3` guest has too. There are no preview 1 or preview 2 imports.

## Serving

A nodule declares operations and implements them; its entry module exports the handler:

```ts
import { defineNodule } from "@townframe/big_ndk_ts/wasi";
import { defineOperation, implement, read } from "@townframe/big_ndk_ts";

const echo = defineOperation<{ text: string }, { text: string }, { Empty: undefined }>({
  nsid: "org.example.echo",
  input: (value) => ({ text: read.string(read.object(value, "input").text, "text") }),
});

export const handler = defineNodule([implement(echo, async (cx, input) => input)]);
```

`serve` answers as the Rust kit's router does: `POST /xrpc/<nsid>` with a JSON body (at most
4 MiB, else `413`), any other route `404 NotFound`, an unserved NSID `404 UnknownOperation`, a
malformed header, body or input `400 InvalidRequest`. A handler's `operation.fail(...)` is answered
as `400 {error, message, operationError}`, externally tagged as serde would. Two `ContextError`s
are answered for the handler: the `x-timeout-ms` budget running out (`{Context: "DeadlineExceeded"}`,
also before the handler when it arrives spent) and a `MissingAuthority` refusal of an outgoing
call, handed to the caller unchanged. Anything else a handler throws is a bug and fails the
component call (`internal-error`).

## The network: `cx.fetch` only

There is no global `fetch`. A handler reaches the network only through `cx.fetch`, which the host's
egress admits by the cartridge's granted `#net` permbinds. Authenticated reads will need the
host to inject a credential; the current kit has no credential API:

- `GET` and `HEAD` only, with no body; credentials in the URL are refused; redirects are never
  followed (a `3xx` is answered as it came).
- The nodule's capability (`x-nodule-capability`, from the incoming request) goes on every
  request; one a caller tries to set is dropped.
- Aborted by the request's budget and by `init.signal`, which cancels the pending `wasi:http`
  import or the body read in flight.
- Answers are buffered (at most 16 MiB) and checked against `content-length`.
- A 403 carrying the egress's refusal envelope rejects with `Refused` instead of answering, so a
  library cannot mistake the host's refusal for the destination's 403. `Refused.find` follows
  `cause` chains, since provider libraries wrap fetch rejections. The envelope is forgeable by
  the destination today; an unforgeable marker from the egress is pending with nodules.

## Globals

`install.ts` installs only what QuickJS lacks: UTF-8 `TextEncoder`/`TextDecoder` (strict; no
streaming decodes), `URL`/`URLSearchParams` from `whatwg-url`, and `Headers`, a buffered `Response`,
`AbortController`/`AbortSignal` (with `timeout` and `any`), `setTimeout`/`clearTimeout`. QuickJS
already has `DOMException`, `queueMicrotask`, `Date.now`, `atob`/`btoa` and `performance`, and no
`console`. This is a workload-specific subset, not a WinterTC conformance claim. Prefer upstream
implementations and standards tests before growing it. None of these APIs grants authority.

## Building a nodule

TypeScript typecheck, then a [Rolldown](https://rolldown.rs) bundle, then componentize-qjs:

- Bundle one ESM file with `platform: "neutral"`, `resolve.mainFields: ["module", "main"]`,
  `external: /^wasi:/`, and make `UNRESOLVED_IMPORT` an error (see
  [forges_nodule/rolldown.config.mjs](../forges_nodule/rolldown.config.mjs)). The entry must
  import `@townframe/big_ndk_ts/wasi` before its libraries, so their module bodies see the globals.
- `BIG_NDK_TS_RUNTIME=<runtime.wasm> node componentize.mjs <bundle.js> <out.wasm>` checks the
  runtime against its pinned SHA-256 and runs componentize-qjs 0.6.2 against `wit/`.

## Local keyvalue (opt in)

Declare `nodule.localState.preferences = { kind: "keyvalue" }` and, on **every** routine
sharing that component, `uses.preferences = { read: true, write: true }`. Request only the
rights needed: `read` covers get, exists and list, `write` covers set and delete. Split
components if the rights differ. Declarations alone grant nothing. The bucket is private to
the cartridge ID on this node, across component instances and revisions; it is not replicated
and **not for credentials**.

Pass `--kv` after `<out.wasm>` and mark `wasmcloud:keyvalue/store@0.2.0` external as well
as `wasi:*`. In the build tool call `checkComponent("handler", wasmPath, recipe.nodule)`
from `@townframe/big_ndk_ts/authoring` for each built component before publishing. It checks
root imports with `wasm-tools`; it cannot infer the names passed to `open` at runtime.

```ts
import store from "wasmcloud:keyvalue/store@0.2.0";

const prefs = await store.open("preferences");
try {
  await prefs.set("flag", new Uint8Array([1]), undefined);
  const bytes = await prefs.get("flag"); // undefined if absent
} finally {
  prefs[Symbol.dispose]();
}
```

Keys are at most 1 KiB UTF-8 and values 1 MiB. Follow the opaque `listKeys` cursor until
it is absent, even on an empty filtered page (128 keys before filtering). Use
`{ ifNotExists: true, ttlMs: undefined }` for atomic insertion. The WIT error variant is
on the rejected error's `payload`; an existing key yields `precondition-failed`. No TTL,
atomics or batch interface. See [the cross-engine guest](fixtures/kv.js).

## Tests

With WIT fetched and `BIG_NDK_TS_RUNTIME` set, from the repository root:

```sh
export TEST_KV_GUEST_WASM="$TMPDIR/kv.wasm"
node src/big_ndk_ts/componentize.mjs src/big_ndk_ts/fixtures/kv.js "$TEST_KV_GUEST_WASM" --kv
cargo nextest run -p big_nodule_rt --features quickjs-kv-test local_kv
```

`pnpm test` (`node --test`, Node 24 strips the types): routing, envelopes, deadline, refusals and
`fetch`'s rules in `nodule.test.ts`; the UTF-8 codec differentially against Node's WHATWG codec in
`encoding.test.ts`. The component edge is exercised end to end by the forges nodule's component
test ([forges_nodule/README.md](../forges_nodule/README.md)).
