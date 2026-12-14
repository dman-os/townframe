import { getQuickJS } from "quickjs-emscripten";
import { readFileSync } from "node:fs";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";

const guest = readFileSync(new URL("dist/guest.js", import.meta.url), "utf8");
const quickJS = await getQuickJS();
export function editor() {
  const vm = quickJS.newContext();
  vm.runtime.setMaxStackSize(2 * 1024 * 1024);
  function evaluate(src) {
    const value = vm.unwrapResult(vm.evalCode(src));
    const out = vm.dump(value);
    value.dispose();
    while (vm.runtime.hasPendingJob()) {
      vm.unwrapResult(vm.runtime.executePendingJobs());
    }
    return out;
  }
  evaluate(guest);
  return {
    snapshot: () => evaluate("frame()"),
    input: (event) => evaluate(`act(${JSON.stringify(event)})`),
    measure: (boxes, geometry) =>
      evaluate(`measure(${JSON.stringify(boxes)},${JSON.stringify(geometry)})`),
    close() {
      evaluate("dispose()");
      vm.dispose();
    },
  };
}

// One request at a time, the viewer displays only completed Blitz frames.
export function painter() {
  const proc = spawn(
    fileURLToPath(new URL("target/release/cm-blitz", import.meta.url)),
    [],
    { stdio: ["pipe", "pipe", "inherit"] },
  );
  const chunks = proc.stdout[Symbol.asyncIterator]();
  let buffer = Buffer.alloc(0);
  async function more() {
    const { value, done } = await chunks.next();
    if (done) throw Error("Blitz stopped before completing a frame");
    buffer = Buffer.concat([buffer, value]);
  }
  async function paint(scene) {
    proc.stdin.write(JSON.stringify(scene) + "\n");
    while (!buffer.includes(10)) await more();
    const split = buffer.indexOf(10);
    const { length, boxes, geometry } = JSON.parse(buffer.subarray(0, split));
    buffer = buffer.subarray(split + 1);
    while (buffer.length < length) await more();
    const png = buffer.subarray(0, length);
    buffer = buffer.subarray(length);
    return { png, boxes, geometry };
  }
  return {
    async render(ed) {
      let frame = ed.snapshot();
      for (let pass = 0; pass < 6; pass++) {
        const { png, boxes, geometry } = await paint(frame.scene);
        const callbacks = ed.measure(boxes, geometry);
        const measured = ed.snapshot();
        if (!callbacks || measured.scene[2] === frame.scene[2]) {
          return { ...measured, png, boxes, geometry };
        }
        frame = measured;
      }
      throw Error("CodeMirror did not settle after six Blitz layout passes");
    },
    close: () => proc.stdin.end(),
  };
}
