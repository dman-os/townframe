import assert from "node:assert/strict";
import { test } from "node:test";
import { TextDecoder, TextEncoder } from "./encoding.ts";

// Node's encoders are the WHATWG Encoding Standard's: the kit's must agree with them byte for byte,
// including where malformed input is replaced and where `fatal` throws.
const native = {
  encoder: new globalThis.TextEncoder(),
  decoder: new globalThis.TextDecoder(),
  fatal: new globalThis.TextDecoder("utf-8", { fatal: true }),
};

/** A deterministic generator, so a failing case reproduces. */
function random(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state * 1664525 + 1013904223) >>> 0;
    return state / 2 ** 32;
  };
}

/** Bytes biased toward UTF-8's lead and continuation bytes and its boundaries. */
function bytes(next: () => number): Uint8Array {
  const interesting = [
    0x00, 0x41, 0x7f, 0x80, 0xbf, 0xc0, 0xc1, 0xc2, 0xdf, 0xe0, 0xed, 0xef,
    0xf0, 0xf4, 0xf5, 0xff, 0x9f, 0xa0, 0x8f, 0x90,
  ];
  return Uint8Array.from({ length: Math.floor(next() * 12) }, () =>
    next() < 0.7
      ? (interesting[Math.floor(next() * interesting.length)] as number)
      : Math.floor(next() * 256),
  );
}

function text(next: () => number): string {
  return String.fromCharCode(
    ...Array.from({ length: Math.floor(next() * 10) }, () => {
      const pick = next();
      // ASCII, BMP, and surrogates (paired or not).
      return pick < 0.3
        ? Math.floor(next() * 0x80)
        : pick < 0.6
          ? Math.floor(next() * 0x10000)
          : 0xd800 + Math.floor(next() * 0x800);
    }),
  );
}

test("decodes as the Encoding Standard does, replacing or throwing on the same inputs", () => {
  const next = random(1);
  const replacing = new TextDecoder();
  const fatal = new TextDecoder("utf-8", { fatal: true });
  for (let round = 0; round < 20_000; round++) {
    const input = bytes(next);
    assert.equal(
      replacing.decode(input),
      native.decoder.decode(input),
      `decode ${input}`,
    );
    let expected: string | undefined;
    try {
      expected = native.fatal.decode(input);
    } catch {
      expected = undefined;
    }
    if (expected === undefined) {
      assert.throws(
        () => fatal.decode(input),
        TypeError,
        `fatal decode ${input}`,
      );
    } else {
      assert.equal(fatal.decode(input), expected, `fatal decode ${input}`);
    }
  }
});

test("encodes as the Encoding Standard does, lone surrogates included", () => {
  const next = random(2);
  const encoder = new TextEncoder();
  for (let round = 0; round < 20_000; round++) {
    const input = text(next);
    assert.deepEqual(
      encoder.encode(input),
      native.encoder.encode(input),
      `encode ${JSON.stringify(input)}`,
    );
  }
});

test("drops a leading BOM unless asked to keep it, and decodes long inputs whole", () => {
  const bom = Uint8Array.of(0xef, 0xbb, 0xbf, 0x61);
  assert.equal(new TextDecoder().decode(bom), "a");
  assert.equal(
    new TextDecoder("utf-8", { ignoreBOM: true }).decode(bom),
    "\ufeffa",
  );
  const long = "é𝄞a".repeat(10_000);
  assert.equal(new TextDecoder().decode(new TextEncoder().encode(long)), long);
});

test("refuses what it does not implement", () => {
  assert.throws(() => new TextDecoder("latin1"), RangeError);
  assert.throws(
    () => new TextDecoder().decode(new Uint8Array(), { stream: true }),
    TypeError,
  );
});
