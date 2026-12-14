import { operation } from "lab:pierre/dom";

const refs = new Map(), tokens = new WeakMap(), callbacks = new Map();
let sequence = 0;
const fnIds = new WeakMap();
const methods = new Set(
  "append appendChild prepend before after insertAdjacentHTML insertBefore removeChild replaceChild replaceChildren remove cloneNode attachShadow getAttribute getAttributeNames setAttribute removeAttribute hasAttribute toggleAttribute querySelector querySelectorAll matches closest contains getBoundingClientRect getClientRects getRootNode scrollTo scrollBy focus blur setProperty removeProperty getPropertyValue add set delete has removeAttributeNS setAttributeNS"
    .split(" "),
);
function encode(value) {
  if (tokens.has(value)) return { ref: tokens.get(value) };
  if (Array.isArray(value)) return value.map(encode);
  return value;
}
function decode(value) {
  if (Array.isArray(value)) return value.map(decode);
  if (value && typeof value === "object" && "ref" in value) {
    return ref(value.ref, value.kind);
  }
  if (value && typeof value === "object") {
    return Object.fromEntries(
      Object.entries(value).map(([key, item]) => [key, decode(item)]),
    );
  }
  return value;
}
function request(op, ...args) {
  const reply = JSON.parse(
    operation(JSON.stringify([op, ...args.map(encode)])),
  );
  if (reply.error) throw Error(reply.error);
  return decode(reply.value);
}
function callback(fn) {
  if (fnIds.has(fn)) return fnIds.get(fn);
  const id = ++sequence;
  fnIds.set(fn, id);
  callbacks.set(id, fn);
  return id;
}
function type(...kinds) {
  return class {
    static [Symbol.hasInstance](candidate) {
      return kinds.includes(candidate?.__kind);
    }
  };
}
function ref(id, kind) {
  if (refs.has(id)) return refs.get(id);
  const handle = new Proxy({}, {
    get(_, key) {
      if (key === "__kind") return kind;
      if (key === "then") return undefined;
      if (key === Symbol.iterator) {
        return function* () {
          yield* request("items", id);
        };
      }
      if (typeof key !== "string") return undefined;
      if (key === "addEventListener" || key === "removeEventListener") {
        return (event, fn, opts) =>
          request(key, id, event, callback(fn), opts ?? null);
      }
      if (methods.has(key)) return (...args) => request("call", id, key, args);
      return request("get", id, key);
    },
    has(_, key) {
      return typeof key === "string" && request("has", id, key);
    },
    set(_, key, value) {
      request("set", id, key, value);
      return true;
    },
  });
  tokens.set(handle, id);
  refs.set(id, handle);
  return handle;
}
function observer(kind) {
  return class {
    constructor(fn) {
      this.handle = request("observe-new", kind, callback(fn));
    }
    observe(target, options) {
      request("observe-start", this.handle, target, options ?? null);
    }
    unobserve(target) {
      request("observe-stop", this.handle, target);
    }
    disconnect() {
      request("observe-drop", this.handle);
    }
  };
}
export function root() {
  return request("root");
}
export function dispatch(id, json) {
  callbacks.get(id)(...decode(JSON.parse(json)));
}

const create = (method, ...args) => request("create", method, args);
globalThis.document = {
  createElement: (...args) => create("createElement", ...args),
  createElementNS: (...args) => create("createElementNS", ...args),
  createTextNode: (...args) => create("createTextNode", ...args),
  createDocumentFragment: () => create("createDocumentFragment"),
  get activeElement() {
    return request("active");
  },
};
// QuickJS exposes ECMAScript, not the web encoding globals Shiki initializes at import.
globalThis.TextEncoder = class {
  encode(input = "") {
    const bytes = [];
    for (const character of String(input)) {
      let cp = character.codePointAt(0);
      if (cp >= 0xd800 && cp <= 0xdfff) cp = 0xfffd;
      if (cp < 0x80) bytes.push(cp);
      else if (cp < 0x800) bytes.push(0xc0 | (cp >> 6), 0x80 | (cp & 63));
      else if (cp < 0x10000) {
        bytes.push(
          0xe0 | (cp >> 12),
          0x80 | ((cp >> 6) & 63),
          0x80 | (cp & 63),
        );
      } else {bytes.push(
          0xf0 | (cp >> 18),
          0x80 | ((cp >> 12) & 63),
          0x80 | ((cp >> 6) & 63),
          0x80 | (cp & 63),
        );}
    }
    return Uint8Array.from(bytes);
  }
  encodeInto(input, target) {
    let read = 0, written = 0;
    for (const character of String(input)) {
      const bytes = this.encode(character);
      if (written + bytes.length > target.length) break;
      target.set(bytes, written);
      written += bytes.length;
      read += character.length;
    }
    return { read, written };
  }
};
globalThis.TextDecoder = class {
  constructor(label = "utf-8", options = {}) {
    if (!/^utf-?8$/i.test(label)) {
      throw RangeError(`Unsupported fixture encoding: ${label}`);
    }
    this.ignoreBOM = Boolean(options.ignoreBOM);
    this.fatal = Boolean(options.fatal);
  }
  decode(input = new Uint8Array(), options = {}) {
    if (options.stream) {
      throw TypeError("Streaming text decode is outside this fixture");
    }
    const bytes = ArrayBuffer.isView(input)
      ? new Uint8Array(input.buffer, input.byteOffset, input.byteLength)
      : new Uint8Array(input);
    let result = "";
    for (let i = 0; i < bytes.length;) {
      const first = bytes[i++];
      if (first < 0x80) {
        result += String.fromCodePoint(first);
        continue;
      }
      const size = first >= 0xf0 && first <= 0xf4
        ? 3
        : first >= 0xe0 && first <= 0xef
        ? 2
        : first >= 0xc2 && first <= 0xdf
        ? 1
        : 0;
      let code = first & ([0, 31, 15, 7][size]);
      let valid = size > 0;
      for (let j = 0; j < size; j++) {
        const next = bytes[i];
        const lo = j === 0 && first === 0xe0
          ? 0xa0
          : j === 0 && first === 0xf0
          ? 0x90
          : 0x80;
        const hi = j === 0 && first === 0xed
          ? 0x9f
          : j === 0 && first === 0xf4
          ? 0x8f
          : 0xbf;
        if (!(next >= lo && next <= hi)) {
          valid = false;
          break;
        }
        i++;
        code = (code << 6) | (next & 63);
      }
      if (!valid) {
        if (this.fatal) throw TypeError("Invalid UTF-8");
        result += "\uFFFD";
      } else if (this.ignoreBOM || code !== 0xfeff || i !== 3) {
        result += String.fromCodePoint(code);
      }
    }
    return result;
  }
};
// Pierre's English hunk counter is the sole Intl consumer in this fixture.
globalThis.Intl ??= {
  PluralRules: class {
    constructor(locale) {
      if (locale !== "en-US") {
        throw RangeError(
          "Only the English fixture is supported",
        );
      }
    }
    select(n) {
      return Number(n) === 1 ? "one" : "other";
    }
  },
};
globalThis.window = globalThis;
globalThis.navigator = {
  userAgent: "Chrome/156",
  platform: "Linux x86_64",
  maxTouchPoints: 0,
};
globalThis.devicePixelRatio = 1;
globalThis.performance = { now: () => request("now") };
Date.now = () => request("wall");
globalThis.requestAnimationFrame = (fn) =>
  request("schedule", "frame", callback(fn), 0);
globalThis.cancelAnimationFrame = (id) => request("cancel", "frame", id);
globalThis.setTimeout = (fn, delay = 0) =>
  request("schedule", "timer", callback(fn), delay);
globalThis.clearTimeout = (id) => request("cancel", "timer", id);
globalThis.ResizeObserver = observer("resize");
globalThis.IntersectionObserver = observer("intersection");
globalThis.getComputedStyle = (node) => request("computed", node);
globalThis.matchMedia = () => ({
  matches: false,
  addEventListener() {},
  removeEventListener() {},
});
globalThis.addEventListener = (name, fn, opts) =>
  request("window-on", name, callback(fn), opts ?? null);
globalThis.removeEventListener = (name, fn) =>
  request("window-off", name, callback(fn));
globalThis.Element = type("html", "svg", "style", "template");
globalThis.HTMLElement = type("html", "style", "template");
globalThis.HTMLStyleElement = type("style");
globalThis.HTMLTemplateElement = type("template");
globalThis.SVGElement = type("svg");
globalThis.DocumentFragment = type("fragment", "shadow");
globalThis.ShadowRoot = type("shadow");
globalThis.Text = type("text");
globalThis.Node = type(
  "html",
  "svg",
  "style",
  "template",
  "fragment",
  "shadow",
  "text",
);
Object.assign(Node, {
  ELEMENT_NODE: 1,
  TEXT_NODE: 3,
  DOCUMENT_FRAGMENT_NODE: 11,
});
// The upstream registration is performed by the same package in the host page. A guest
// wrapper for a diffs-container refers to that real custom element and its real shadow root.
globalThis.customElements = {
  get: (name) => name === "diffs-container" ? HTMLElement : undefined,
};
globalThis.console = Object.fromEntries(
  ["debug", "log", "warn", "error"].map((level) => [level, (...args) =>
    request(
      "log",
      level,
      args.map((value) =>
        value instanceof Error ? `${value}\n${value.stack}` : String(value)
      ),
    )]
  ),
);
