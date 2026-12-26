import init, { boot, trace_to_console } from "./big_node_web.js";
import { download } from "./download.js";

// The shell can finish first. Listen before the first await so that neither
// port is lost, even if the node is still waiting for another tab to close.
const ports = new Promise((resolve) => {
  self.addEventListener("message", (event) => resolve(event.data), {
    once: true,
  });
});

async function resource(url) {
  const response = await fetch(url);
  if (!response.ok) throw new Error(`${url}: HTTP ${response.status}`);
  return response;
}

async function start() {
  const params = new URL(self.location.href).searchParams;
  const wasm = download("./big_node_web_bg.wasm", (bytes, done) => {
    self.postMessage({ bytes, done });
  });
  const [, core, settings] = await Promise.all([
    init({ module_or_path: wasm }),
    resource("./micros_nodule_guest.wasm").then((r) => r.arrayBuffer()),
    resource("./fixture.json").then((r) => r.json()),
  ]);
  trace_to_console(params.get("trace") ?? "warn");

  // Keep the lock until the shell terminates this worker. Never steal it:
  // two nodes opening the same OPFS store can corrupt the reader's data.
  const serve = async () => {
    self.postMessage({ stage: "opening" });
    const relay =
      typeof settings.relay_url === "string" ? settings.relay_url : undefined;
    // The public host is selected at build time, never by a link.
    const defaultMother = "{{defaultMotherTicket}}";
    const node = await boot(
      params.has("ephemeral"),
      new Uint8Array(core),
      relay,
      defaultMother,
    );
    const { operatorPort, guestPort } = await ports;
    node.serve_port(operatorPort);
    node.serve_guest_port(guestPort);
    self.postMessage({ ready: true });
    await new Promise((resolve) => {
      self.onmessage = ({ data }) => {
        if (data.stop) resolve();
      };
    });
    await node.stop();
    self.postMessage({ done: true });
  };
  await navigator.locks.request(
    "big-node-web",
    { ifAvailable: true },
    (lock) => {
      if (lock) return serve();
      self.postMessage({ stage: "waiting" });
      return navigator.locks.request("big-node-web", serve);
    },
  );
}

start().catch((error) => self.postMessage({ failed: String(error) }));
