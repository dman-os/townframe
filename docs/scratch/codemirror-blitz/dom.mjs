// A JS DOM for CodeMirror, not a layout engine. Feed the measured Blitz boxes back
// into EditorView's scheduled measure phase. Only short, unwrapped LTR lines here.
import { parseHTML } from "linkedom/worker";
const { document, window } = parseHTML(
  "<html><head></head><body><main></main></body></html>",
);
const width = 920, height = 500;
const frames = new Map();
let next = 0;
const style = {
  direction: "ltr",
  whiteSpace: "pre",
  lineHeight: "26px",
  fontSize: "16px",
  paddingTop: "0px",
  paddingBottom: "0px",
  paddingLeft: "0px",
  paddingRight: "0px",
  overflowX: "visible",
  overflowY: "visible",
  position: "static",
  tabSize: "4",
  transform: "none",
};
Object.assign(globalThis, {
  document,
  window,
  innerWidth: width,
  innerHeight: height,
  pageXOffset: 0,
  pageYOffset: 0,
  navigator: { userAgent: "Blitz", platform: "Linux" },
  MutationObserver: window.MutationObserver,
  Node: window.Node,
  HTMLElement: window.HTMLElement,
  Window: class Window {
    static [Symbol.hasInstance](value) {
      return value === window;
    }
  },
  getComputedStyle: () => style,
  // The entire document is painted; the viewer handles scrolling the image.
  scrollBy() {},
  requestAnimationFrame(fn) {
    frames.set(++next, fn);
    return next;
  },
  cancelAnimationFrame(id) {
    frames.delete(id);
  },
  setTimeout(fn) {
    frames.set(++next, fn);
    return next;
  },
  clearTimeout(id) {
    frames.delete(id);
  },
  console: {
    error(...args) {
      throw args.find((a) => a instanceof Error) ?? Error(args.join(" "));
    },
    warn(message) {
      throw Error(String(message));
    },
  },
});
document.getSelection = () => null;
document.hasFocus = () => false;
const rect = (x, y, w, h) => ({
  x,
  y,
  left: x,
  top: y,
  width: w,
  height: h,
  right: x + w,
  bottom: y + h,
});
let boxes = new WeakMap();
const viewport = rect(0, 0, width, height);
const element = window.HTMLElement.prototype;
element.getBoundingClientRect = function () {
  if (boxes.has(this)) return boxes.get(this);
  if (this.classList.contains("cm-line")) return rect(0, 0, width, 26);
  return viewport;
};
element.getClientRects = function () {
  return [this.getBoundingClientRect()];
};
for (
  const prop of [
    "clientHeight",
    "offsetHeight",
    "scrollHeight",
    "clientWidth",
    "offsetWidth",
    "scrollWidth",
  ]
) {
  Object.defineProperty(element, prop, {
    get() {
      return this
        .getBoundingClientRect()[prop.endsWith("Height") ? "height" : "width"];
    },
  });
}
element.scrollTop = element.scrollLeft = 0;
// Reuse the last painted row's Parley advances. A temporary font-calibration
// node won't be in the previous snapshot, and still needs an estimate.
let rowMetrics = new WeakMap();
document.createRange = () => ({
  setStart(node, offset) {
    this.node = node;
    this.from = offset;
  },
  setEnd(node, offset) {
    this.to = offset;
  },
  getClientRects() {
    const line = this.node.parentElement.closest(".cm-line") ??
      this.node.parentElement;
    const { x, y, height } = line.getBoundingClientRect();
    const stops = rowMetrics.get(line);
    if (!stops) {
      return [
        rect(x + this.from * 9.64, y, (this.to - this.from) * 9.64, height),
      ];
    }
    let prefix = 0;
    for (let node = this.node; node !== line; node = node.parentNode) {
      for (let prev = node.previousSibling; prev; prev = prev.previousSibling) {
        prefix += prev.textContent.length;
      }
    }
    const at = (n) =>
      (stops.find(([, offset]) => offset >= prefix + n) ?? stops.at(-1))[0];
    return [rect(at(this.from), y, at(this.to) - at(this.from), height)];
  },
  getBoundingClientRect() {
    return this.getClientRects()[0];
  },
});
let measured;
export function snapshot(css) {
  const root = document.querySelector("main");
  const selectors =
    ".cm-editor,.cm-scroller,.cm-gutters,.cm-content,.cm-line,.cm-gutterElement,.lab-caret";
  measured = [...root.querySelectorAll(selectors)];
  const clone = root.cloneNode(true);
  clone.querySelectorAll(selectors).forEach((el, i) =>
    el.setAttribute("data-box", i)
  );
  const rows = root.querySelectorAll(".cm-line");
  const canvasHeight = Math.max(height, rows.length * 26 + 44);
  return [
    width,
    canvasHeight,
    `<!doctype html><html><head><style>${css}</style></head><body>${clone.outerHTML}</body></html>`,
  ];
}
export function measure(layout, geometry) {
  rowMetrics = new WeakMap();
  document.querySelectorAll(".cm-line").forEach((el, i) =>
    rowMetrics.set(el, geometry[i].stops)
  );
  boxes = new WeakMap();
  measured.forEach((node, i) => boxes.set(node, rect(...layout[i])));
  const batch = [...frames.keys()];
  for (const id of batch) {
    const fn = frames.get(id);
    frames.delete(id);
    fn?.(Date.now());
  }
  return batch.length;
}
