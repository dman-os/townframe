// WHATWG `TextEncoder` and `TextDecoder` for UTF-8, which QuickJS lacks, installed on `globalThis`
// where they are missing as soon as this module is evaluated: `install.ts` imports it first,
// because the module bodies of whatwg-url and other libraries construct encoders when they load.

/**
 * WHATWG `TextEncoder`: UTF-8, with a lone surrogate encoded as U+FFFD.
 */
export class TextEncoder {
  readonly encoding = "utf-8";

  encode(input = ""): Uint8Array {
    const text = String(input);
    const bytes = new Uint8Array(text.length * 3);
    let length = 0;
    for (let index = 0; index < text.length; index++) {
      let code = text.charCodeAt(index);
      if (code >= 0xd800 && code <= 0xdfff) {
        const next = text.charCodeAt(index + 1);
        if (code <= 0xdbff && next >= 0xdc00 && next <= 0xdfff) {
          code = 0x10000 + ((code - 0xd800) << 10) + (next - 0xdc00);
          index++;
        } else {
          code = 0xfffd;
        }
      }
      if (code < 0x80) {
        bytes[length++] = code;
      } else if (code < 0x800) {
        bytes[length++] = 0xc0 | (code >> 6);
        bytes[length++] = 0x80 | (code & 0x3f);
      } else if (code < 0x10000) {
        bytes[length++] = 0xe0 | (code >> 12);
        bytes[length++] = 0x80 | ((code >> 6) & 0x3f);
        bytes[length++] = 0x80 | (code & 0x3f);
      } else {
        bytes[length++] = 0xf0 | (code >> 18);
        bytes[length++] = 0x80 | ((code >> 12) & 0x3f);
        bytes[length++] = 0x80 | ((code >> 6) & 0x3f);
        bytes[length++] = 0x80 | (code & 0x3f);
      }
    }
    return bytes.slice(0, length);
  }
}

/**
 * WHATWG `TextDecoder` for UTF-8 only: a leading BOM is dropped unless `ignoreBOM`, and a malformed
 * sequence decodes as U+FFFD, or throws a `TypeError` when `fatal`. Streaming decodes are not
 * supported.
 */
export class TextDecoder {
  readonly encoding = "utf-8";
  readonly fatal: boolean;
  readonly ignoreBOM: boolean;

  constructor(
    label = "utf-8",
    options: { fatal?: boolean; ignoreBOM?: boolean } = {},
  ) {
    if (!/^\s*(utf-?8|unicode-1-1-utf-8)\s*$/i.test(label)) {
      throw new RangeError(`TextDecoder supports utf-8 only, not ${label}`);
    }
    this.fatal = options.fatal === true;
    this.ignoreBOM = options.ignoreBOM === true;
  }

  decode(
    input?: ArrayBuffer | ArrayBufferView,
    options?: { stream?: boolean },
  ): string {
    if (options?.stream) {
      throw new TypeError("TextDecoder does not support streaming decodes");
    }
    const bytes =
      input === undefined
        ? new Uint8Array()
        : ArrayBuffer.isView(input)
          ? new Uint8Array(input.buffer, input.byteOffset, input.byteLength)
          : new Uint8Array(input);
    let index =
      !this.ignoreBOM &&
      bytes[0] === 0xef &&
      bytes[1] === 0xbb &&
      bytes[2] === 0xbf
        ? 3
        : 0;
    const units: number[] = [];
    let text = "";
    const malformed = () => {
      if (this.fatal) {
        throw new TypeError("the input is not valid UTF-8");
      }
      units.push(0xfffd);
    };
    while (index < bytes.length) {
      const first = bytes[index] as number;
      // The length of the sequence `first` leads, and the bounds of its second byte (which rule
      // out overlong forms, surrogates and code points past U+10FFFF).
      const [length, low, high] =
        first < 0x80
          ? [1, 0, 0]
          : first >= 0xc2 && first <= 0xdf
            ? [2, 0x80, 0xbf]
            : first === 0xe0
              ? [3, 0xa0, 0xbf]
              : first === 0xed
                ? [3, 0x80, 0x9f]
                : first >= 0xe1 && first <= 0xef
                  ? [3, 0x80, 0xbf]
                  : first === 0xf0
                    ? [4, 0x90, 0xbf]
                    : first === 0xf4
                      ? [4, 0x80, 0x8f]
                      : first >= 0xf1 && first <= 0xf3
                        ? [4, 0x80, 0xbf]
                        : [0, 0, 0];
      if (length === 1) {
        units.push(first);
        index++;
      } else if (length === 0) {
        malformed();
        index++;
      } else {
        let code = first & (0xff >> (length + 1));
        let read = 1;
        for (; read < length; read++) {
          const byte = bytes[index + read];
          const [min, max] = read === 1 ? [low, high] : [0x80, 0xbf];
          if (byte === undefined || byte < min || byte > max) {
            break;
          }
          code = (code << 6) | (byte & 0x3f);
        }
        if (read < length) {
          // A truncated sequence is one error, and the byte that broke it starts the next.
          malformed();
          index += read;
        } else {
          if (code >= 0x10000) {
            units.push(
              0xd800 + ((code - 0x10000) >> 10),
              0xdc00 + ((code - 0x10000) & 0x3ff),
            );
          } else {
            units.push(code);
          }
          index += length;
        }
      }
      if (units.length >= 8192) {
        text += String.fromCharCode(...units);
        units.length = 0;
      }
    }
    return text + String.fromCharCode(...units);
  }
}

for (const [name, value] of Object.entries({ TextEncoder, TextDecoder })) {
  if (!(name in globalThis)) {
    Object.defineProperty(globalThis, name, {
      value,
      writable: true,
      configurable: true,
    });
  }
}
