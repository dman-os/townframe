import { download } from "./download.js";

const opening = document.getElementById("opening");
const progress = opening.querySelector("progress");
const status = opening.querySelector("[role=status]");
const percent = opening.querySelector("[aria-hidden]");
const alert = opening.querySelector("[role=alert]");
const retry = opening.querySelector("button");
retry.onclick = () => location.reload();

const mode = new URLSearchParams(location.search).get("theme");
try {
  const scheme =
    mode === "light" || mode === "dark"
      ? mode
      : localStorage.getItem("daytxt.theme");
  if (scheme === "light" || scheme === "dark")
    opening.style.colorScheme = scheme;
} catch (error) {
  // If the browser blocks storage, keep the system colours. The shell reports
  // whether it can actually open its local data, independently of this choice.
  if (error.name !== "SecurityError") throw error;
}

const shell = { bytes: 0, done: false };
const node = { bytes: 0, done: false };
let stage = "starting";
const messages = {
  starting: "Starting daytxt…",
  waiting:
    "Daytxt is open in another tab. Close the other tab to continue here.",
  opening: "Opening your cabinet…",
  tools: "Preparing your tools…",
};

function render() {
  const downloading = !shell.done || !node.done;
  if (downloading) {
    progress.value = shell.bytes + node.bytes;
    percent.textContent = `${Math.floor(progress.position * 100)}%`;
  } else {
    progress.removeAttribute("value");
    percent.textContent = "";
  }
  // Keep frequent byte changes out of the live region.
  const message = downloading ? "Downloading daytxt" : messages[stage];
  if (message !== status.textContent) status.textContent = message;
  progress.setAttribute("aria-label", message);
}

let worker;
function failed(message, detail) {
  worker?.terminate();
  alert.textContent = message;
  if (detail) {
    const details = document.createElement("details");
    const summary = document.createElement("summary");
    summary.textContent = "Technical details";
    const pre = document.createElement("pre");
    pre.textContent = detail;
    const copy = document.createElement("button");
    copy.type = "button";
    copy.textContent = "Copy details";
    copy.onclick = async () => {
      try {
        await navigator.clipboard.writeText(detail);
        copy.textContent = "Copied";
      } catch {
        copy.textContent = "Select and copy above";
      }
    };
    details.append(summary, pre, copy);
    alert.append(details);
  }
  retry.hidden = false;
}

export function storageFailed(reason) {
  console.error("[daytxt] storage failed:", reason);
  failed("Daytxt couldn’t open this browser’s storage.", String(reason));
}

// Start the worker before importing the shell. A fast failure (including a
// worker script that never loads) must still reach a slow shell's connectNode.
const connected = new Promise((resolve, reject) => {
  worker = new Worker("./node-worker.js", { type: "module" });
  worker.onerror = (event) =>
    reject(new Error(event.message || "Could not load the node worker"));
  worker.onmessage = ({ data }) => {
    if (data.failed) reject(new Error(data.failed));
    else if (data.ready) resolve();
    else {
      if (data.stage) stage = data.stage;
      else Object.assign(node, data);
      render();
    }
  };
});
connected.catch((error) => {
  console.error("[daytxt] node worker failed:", error);
  const text = String(error?.message ?? error);
  if (text.includes("the envelope does not open under this key and context")) {
    failed(
      "Daytxt couldn’t unlock the saved cabinet because this browser’s encryption key doesn’t match its stored data. Do not clear site data if you have unsynced local notes—close other Daytxt tabs and try again, or inspect the technical details below before resetting storage.",
      text,
    );
  } else {
    failed("Daytxt couldn’t open your cabinet on this device.", text);
  }
});

// Rust owns the two channels and the worker from here until the shell closes.
export async function connectNode(operatorPort, guestPort) {
  worker?.postMessage({ operatorPort, guestPort }, [operatorPort, guestPort]);
  await connected;
  worker.onmessage = null;
  worker.onerror = null;
  stage = "tools";
  render();
  return worker;
}

export function finishOpening() {
  // A node failure still leaves the shell's built-in tools usable.
  if (alert.textContent) {
    const main = document.getElementById("main");
    main.inert = true;
    const proceed = document.createElement("button");
    proceed.textContent = "Continue without Cabinet";
    proceed.onclick = () => {
      main.inert = false;
      opening.remove();
    };
    retry.after(proceed);
  } else {
    opening.remove();
  }
}

async function start() {
  render();
  const [bindings, response] = await Promise.all([
    import("./daytxt_web.js"),
    download("./daytxt_web_bg.wasm", (bytes, done) => {
      shell.bytes = bytes;
      shell.done = done;
      render();
    }),
  ]);
  await bindings.default({ module_or_path: response });
}

// The generated bindings import connectNode from this same module. Don't hold
// module evaluation open waiting for them, or the two imports would deadlock.
start().catch((error) => {
  failed("Daytxt couldn’t start. Check your connection and try again.");
  console.error(error);
});
