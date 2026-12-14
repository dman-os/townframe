import assert from "node:assert/strict";
import { test } from "node:test";
import { checkWorld } from "./world.ts";

const kv = ["wasmcloud:keyvalue/store@0.2.0", "wasmcloud:keyvalue/types@0.2.0"];
const localState = {
  prefs: { kind: "keyvalue" },
  credentials: { kind: "sqlite" },
};
const routine = (
  uses: Record<string, { read?: boolean; write?: boolean }>,
  component = "handler",
) => ({ impl: { component }, uses });

test("KV imports match the rights of every routine sharing this component", () => {
  const reader = routine({ prefs: { read: true } });
  const writer = routine({ prefs: { write: true } });
  const plain = routine({});
  const check = (imports: string[], a = reader, b = reader) =>
    checkWorld("handler", imports, { localState, routines: { a, b } });
  check(kv);
  assert.throws(
    () => checkWorld("unused", kv, { localState, routines: { reader } }),
    /unused/,
  );
  check([], plain, plain);
  check(kv, reader, routine({}, "other"));
  assert.throws(() => check(kv, reader, writer), /handler.*b/);
  assert.throws(() => check(kv, reader, plain), /handler.*b/);
  assert.throws(() => check(kv, plain, plain), /handler.*a/);
  assert.throws(() => check([], reader), /handler.*a/);
  assert.throws(() => check(kv, routine({ prefs: {} })), /prefs/);
  assert.throws(
    () => check(kv, routine({ credentials: { read: true } })),
    /KV/,
  );
  for (const extra of [
    "wasmcloud:keyvalue/cas@0.2.0",
    "wasi:keyvalue/store@0.2.0-draft",
    "wasmcloud:keyvalue/store@0.3.0",
  ])
    assert.throws(() => check([...kv, extra]), /handler/);
  assert.throws(() => check(kv.slice(0, 1)), /handler/);
});
