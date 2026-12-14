import { fixture } from "./fixture.mjs";

const params = new URLSearchParams(location.search);
const mode = params.get("run") || "pair";
const count = Math.min(512, Math.max(4, Number(params.get("files")) || 128));
const specs = {
  rust: ["Rust port", "Dioxus · Wasm"],
  quickjs: ["Upstream Pierre", "QuickJS · Wasm"],
  browser: ["Upstream Pierre", "Browser JS control"],
};
const variants = mode === "pair"
  ? ["rust", "quickjs"]
  : specs[mode]
  ? [mode]
  : ["rust", "quickjs"];
const sample = fixture(count);
const panes = document.getElementById("panes");
panes.style.setProperty("--panes", variants.length);
document.getElementById("fixture").textContent = `${count} files · ${
  count * 4
} hunks`;
for (const anchor of document.querySelectorAll("[data-mode]")) {
  if (anchor.dataset.mode === mode) anchor.setAttribute("aria-current", "page");
}
const firstFrame = () => new Promise(requestAnimationFrame);
function scroller(root) {
  return root.dataset.runtime === "rust" ? root.firstElementChild : root;
}
function shadowRows(root) {
  return [...root.querySelectorAll("diffs-container, [data-dioxus-shadow]")]
    .flatMap(
      (node) => [...(node.shadowRoot?.querySelectorAll("[data-line]") ?? [])],
    );
}
window.experiment = {};
async function pane(variant) {
  const [title, runtime] = specs[variant];
  const section = document.createElement("section");
  section.className = "pane";
  section.innerHTML =
    '<header><h2></h2><p class="status" role="status"></p></header><div class="output" tabindex="0"></div>';
  section.querySelector("h2").textContent = title;
  const status = section.querySelector(".status");
  status.textContent = `${runtime} · Loading`;
  const root = section.querySelector(".output");
  root.id = variant;
  root.dataset.runtime = variant;
  root.setAttribute("aria-label", `${title} — ${runtime}`);
  panes.append(section);
  const begun = performance.now();
  try {
    let stats;
    if (variant === "rust") {
      const { default: init, mount } = await import("./rust.js");
      await init();
      mount(root.id, sample);
    } else if (variant === "quickjs") {
      // Registers the real diffs-container element, but does not construct a CodeView in the host.
      await import("./upstream.mjs");
      const { mountGuest } = await import("./host.mjs");
      ({ stats } = await mountGuest(root, sample));
    } else {
      const { mountPierre, preparePierre } = await import("./upstream.mjs");
      await preparePierre();
      mountPierre(root, sample);
    }
    const deadline = performance.now() + 8000;
    while (!shadowRows(root).length) {
      if (performance.now() >= deadline) throw Error("No diff rows mounted");
      await firstFrame();
    }
    status.textContent = runtime;
    root.dataset.ready = "";
    window.experiment[variant] = {
      stats,
      mountMs: performance.now() - begun,
      jump(fraction) {
        const target = scroller(root);
        target.scrollTop = (target.scrollHeight - target.clientHeight) *
          fraction;
      },
      sample() {
        const target = scroller(root),
          bounds = target.getBoundingClientRect(),
          rows = shadowRows(root);
        const visible = rows.filter((row) => {
          const r = row.getBoundingClientRect();
          return r.height > 0 && r.top < bounds.bottom && r.bottom > bounds.top;
        });
        return {
          top: target.scrollTop,
          height: target.scrollHeight,
          rendered: rows.length,
          visible: visible.map((row) => row.textContent.trim()).filter(Boolean),
        };
      },
    };
  } catch (err) {
    root.dataset.error = String(err);
    status.textContent = `${runtime} · Failed`;
    const message = document.createElement("pre");
    message.className = "error";
    message.textContent = String(err);
    root.replaceChildren(message);
    console.error(err);
  }
}
await Promise.all(variants.map(pane));
for (const button of document.querySelectorAll("[data-jump]")) {
  button.disabled = !Object.keys(window.experiment).length;
  button.addEventListener("click", () => {
    for (const runner of Object.values(window.experiment)) {
      runner.jump(Number(button.dataset.jump));
    }
  });
}
