import { instantiate } from "./component/pierre.js";

const properties = new Set(
  `style dataset classList childNodes children firstChild lastChild firstElementChild lastElementChild nextSibling previousSibling nextElementSibling previousElementSibling parentElement parentNode shadowRoot assignedSlot textContent innerHTML outerHTML nodeType nodeName tagName localName clientHeight clientWidth scrollHeight scrollWidth scrollTop scrollLeft offsetHeight offsetWidth offsetTop offsetLeft offsetParent isConnected length content activeElement tabIndex id className slot type matches value cssText display position overflow overflowX overflowY width height top left bottom right paddingLeft paddingRight marginLeft marginRight contain visibility direction lineHeight pointerEvents cursor gridTemplateColumns`
    .split(/\s+/),
);
const writable = new Set(
  `textContent innerHTML scrollTop scrollLeft tabIndex id className slot type cssText display position overflow overflowX overflowY overflowAnchor width height top left bottom right gap contain isolation flexDirection pointerEvents cursor padding paddingLeft paddingRight paddingTop paddingBottom margin marginTop marginBottom marginLeft marginRight gridTemplateColumns`
    .split(/\s+/),
);
const methods = new Set(
  `append appendChild prepend before after insertAdjacentHTML insertBefore removeChild replaceChild replaceChildren remove cloneNode attachShadow getAttribute getAttributeNames setAttribute removeAttribute hasAttribute toggleAttribute querySelector querySelectorAll matches closest contains getBoundingClientRect getClientRects getRootNode scrollTo scrollBy focus blur setProperty removeProperty getPropertyValue add set delete has removeAttributeNS setAttributeNS`
    .split(/\s+/),
);
const tags = new Set(
  "div pre code span style template slot button p svg use path rect circle line polyline g symbol title"
    .split(" "),
);
const events = new Set(
  "scroll wheel touchstart pointerdown pointerup pointerover pointerout pointermove pointerleave pointerenter click keydown keyup resize"
    .split(" "),
);
function allow(condition, message) {
  if (!condition) throw Error(`DOM spike: ${message}`);
}
function rect(r) {
  return {
    x: r.x,
    y: r.y,
    left: r.left,
    top: r.top,
    right: r.right,
    bottom: r.bottom,
    width: r.width,
    height: r.height,
  };
}
function classify(value) {
  if (value instanceof ShadowRoot) return "shadow";
  if (value instanceof DocumentFragment) return "fragment";
  if (value instanceof SVGElement) return "svg";
  if (value instanceof HTMLStyleElement) return "style";
  if (value instanceof HTMLTemplateElement) return "template";
  if (value instanceof HTMLElement) return "html";
  if (value instanceof Text) return "text";
  if (value instanceof DOMStringMap) return "dataset";
  if (value instanceof CSSStyleDeclaration) return "style-map";
  if (value instanceof DOMTokenList) return "class-list";
  return undefined;
}
export async function mountGuest(root, patch) {
  const handles = new Map(),
    reverse = new WeakMap(),
    observers = new Map(),
    listeners = [],
    scheduled = new Map();
  const stats = {
    calls: 0,
    sent: 0,
    received: 0,
    measures: 0,
    hostMs: 0,
    guests: [],
  };
  let sequence = 0, guest, error;
  function encode(value) {
    if (value === undefined || value === null || typeof value !== "object") {
      return value;
    }
    if (
      value === document || value === window ||
      (value instanceof Element && value.contains(root) && value !== root)
    ) return null;
    if (value instanceof DOMRectReadOnly) return rect(value);
    if (
      Array.isArray(value) || value instanceof NodeList ||
      value instanceof HTMLCollection || value instanceof DOMRectList
    ) return Array.from(value, encode);
    const kind = classify(value);
    allow(kind, `cannot encode ${Object.prototype.toString.call(value)}`);
    let id = reverse.get(value);
    if (!id) {
      id = ++sequence;
      handles.set(id, value);
      reverse.set(value, id);
    }
    return { ref: id, kind };
  }
  const handle = (id) => {
    allow(handles.has(id), `unknown handle ${id}`);
    return handles.get(id);
  };
  function decode(value) {
    if (Array.isArray(value)) return value.map(decode);
    if (value && typeof value === "object" && Object.hasOwn(value, "ref")) {
      return handle(value.ref);
    }
    return value;
  }
  function run(label, invoke) {
    const t = performance.now(), n = stats.calls;
    const outcome = invoke();
    stats.guests.push({
      label,
      ms: performance.now() - t,
      calls: stats.calls - n,
    });
    if (stats.guests.length > 2048) stats.guests.shift();
    if (outcome) {
      error = outcome;
      root.dataset.error = outcome;
      console.error(outcome);
    }
    return outcome;
  }
  function notify(id, args) {
    if (!error) run("callback", () => guest.notify(id, JSON.stringify(args)));
  }
  function listen(target, name, id, options) {
    allow(events.has(name), `event ${name}`);
    if (
      listeners.some((e) => e[0] === target && e[1] === name && e[2] === id)
    ) return;
    const listener = (e) =>
      notify(id, [{
        type: e.type,
        target: encode(e.target),
        currentTarget: encode(target),
        clientX: e.clientX,
        clientY: e.clientY,
        button: e.button,
        buttons: e.buttons,
        shiftKey: e.shiftKey,
        key: e.key,
        deltaY: e.deltaY,
      }]);
    listeners.push([target, name, id, listener, options ?? false]);
    target.addEventListener(name, listener, options ?? false);
  }
  function unlisten(target, name, id) {
    const index = listeners.findIndex((e) =>
      e[0] === target && e[1] === name && e[2] === id
    );
    if (index >= 0) {
      const [t, n, , fn, opts] = listeners.splice(index, 1)[0];
      t.removeEventListener(n, fn, opts);
    }
  }
  function dispatch([op, a, b, c, d]) {
    switch (op) {
      case "root":
        return encode(root);
      case "active":
        return encode(
          root.contains(document.activeElement) ? document.activeElement : null,
        );
      case "now":
        return performance.now();
      case "wall":
        return Date.now();
      case "create": {
        allow(
          [
            "createElement",
            "createElementNS",
            "createTextNode",
            "createDocumentFragment",
          ].includes(a),
          a,
        );
        if (a === "createElement" || a === "createElementNS") {
          allow(
            tags.has(b.at(-1)) || b.at(-1) === "diffs-container",
            `tag ${b.at(-1)}`,
          );
        }
        return encode(document[a](...b));
      }
      case "get": {
        const object = handle(a);
        if (
          !(properties.has(b) || /^\d+$/.test(b) ||
            object instanceof DOMStringMap)
        ) return undefined;
        if (/^(client|offset|scroll)(Width|Height|Top|Left)$/.test(b)) {
          stats.measures++;
        }
        return encode(object[b]);
      }
      case "has": {
        const object = handle(a);
        return object instanceof DOMStringMap
          ? Object.hasOwn(object, b)
          : properties.has(b) && b in object;
      }
      case "set": {
        const object = handle(a);
        allow(writable.has(b) || object instanceof DOMStringMap, `write ${b}`);
        object[b] = decode(c);
        break;
      }
      case "call": {
        const object = handle(a);
        allow(
          methods.has(b) && typeof object[b] === "function",
          `${object.nodeName ?? classify(object)}.${b}()`,
        );
        if (b.startsWith("getBounding") || b.startsWith("getClientRect")) {
          stats.measures++;
        }
        return encode(object[b](...decode(c)));
      }
      case "computed":
        stats.measures++;
        return encode(getComputedStyle(decode(a)));
      case "items":
        return Array.from(handle(a), encode);
      case "log":
        console[a]("[Pierre guest]", ...b);
        break;
      case "addEventListener":
        listen(handle(a), b, c, d);
        break;
      case "removeEventListener":
        unlisten(handle(a), b, c);
        break;
      case "window-on":
        listen(window, a, b, c);
        break;
      case "window-off":
        unlisten(window, a, b);
        break;
      case "schedule": {
        const id = ++sequence;
        const fire = (timestamp) => {
          scheduled.delete(id);
          notify(b, a === "frame" ? [timestamp] : []);
        };
        const native = a === "frame"
          ? requestAnimationFrame(fire)
          : setTimeout(fire, c);
        scheduled.set(
          id,
          a === "frame"
            ? () => cancelAnimationFrame(native)
            : () => clearTimeout(native),
        );
        return id;
      }
      case "cancel": {
        scheduled.get(b)?.();
        scheduled.delete(b);
        break;
      }
      case "observe-new": {
        const id = ++sequence;
        const Observer = a === "resize" ? ResizeObserver : IntersectionObserver;
        observers.set(
          id,
          new Observer((entries) =>
            notify(b, [entries.map((e) => ({
              target: encode(e.target),
              contentRect: e.contentRect && rect(e.contentRect),
              borderBoxSize: e.borderBoxSize?.map((v) => ({
                inlineSize: v.inlineSize,
                blockSize: v.blockSize,
              })),
              contentBoxSize: e.contentBoxSize?.map((v) => ({
                inlineSize: v.inlineSize,
                blockSize: v.blockSize,
              })),
              isIntersecting: e.isIntersecting,
              intersectionRatio: e.intersectionRatio,
            }))])
          ),
        );
        return id;
      }
      case "observe-start":
        observers.get(a).observe(decode(b), c ?? undefined);
        break;
      case "observe-stop":
        observers.get(a).unobserve(decode(b));
        break;
      case "observe-drop":
        observers.get(a).disconnect();
        observers.delete(a);
        break;
      default:
        throw Error(`Unknown DOM operation ${op}`);
    }
  }
  function operation(args) {
    const start = performance.now();
    let response;
    try {
      response = JSON.stringify({ value: dispatch(JSON.parse(args)) });
    } catch (err) {
      response = JSON.stringify({ error: String(err) });
    }
    stats.calls++;
    stats.sent += args.length;
    stats.received += response.length;
    stats.hostMs += performance.now() - start;
    return response;
  }
  const modules = new Map();
  const names = (await import("./modules.js")).default;
  await Promise.all(names.map(async (name) => {
    const response = await fetch(
      new URL(`./component/${name}`, import.meta.url),
    );
    modules.set(name, await WebAssembly.compileStreaming(response));
  }));
  guest = await instantiate((name) => modules.get(name), {
    "lab:pierre/dom": { operation },
  });
  run("mount", () => guest.start(patch));
  const deadline = performance.now() + 15000;
  for (;;) {
    const state = guest.status();
    if (error || state.startsWith("error:")) throw Error(error ?? state);
    if (state === "ready") break;
    if (performance.now() >= deadline) {
      throw Error("QuickJS never completed mounting");
    }
    await new Promise(requestAnimationFrame);
  }
  return { stats, jump: (fraction) => run("jump", () => guest.jump(fraction)) };
}
