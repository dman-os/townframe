import { setTimeout as delay } from "node:timers/promises";
import type { CDPSession, Page } from "@playwright/test";

// Take both endpoints on Chromium's clock. Timestamp is monotonic wall time;
// threadTicks makes TaskDuration CPU time spent in renderer main-thread tasks.
export async function sampleRendererIdle(cdp: CDPSession, state: string) {
  const read = async () => {
    const { metrics } = await cdp.send("Performance.getMetrics");
    const seconds = (name: string) => {
      const metric = metrics.find((m) => m.name === name);
      if (!metric) throw new Error(`Chromium did not report ${name}`);
      return metric.value;
    };
    return { wall: seconds("Timestamp"), task: seconds("TaskDuration") };
  };
  await cdp.send("Performance.enable", { timeDomain: "threadTicks" });
  try {
    const start = await read();
    await delay(5_000); // No input, polling, snapshots, or requests from the driver.
    const end = await read();
    const wallMs = 1000 * (end.wall - start.wall);
    const rendererTaskMs = 1000 * (end.task - start.task);
    return {
      state,
      wallMs,
      rendererTaskMs,
      percentOfOneThread: (100 * rendererTaskMs) / wallMs,
    };
  } finally {
    await cdp.send("Performance.disable");
  }
}

// A post-run inventory: never fetch a component for sizing until all timed actions,
// idle samples and natural Resource Timing entries are recorded. Size even the indexed
// components no user action activated (e.g. Counter); missing packages have no entry.
export async function servedGuestSizes(page: Page) {
  return page.evaluate(async () => {
    const get = async (path: string) => {
      const response = await fetch(path, {
        mode: "same-origin",
        cache: "no-store",
      });
      if (!response.ok) throw new Error(`GET ${path}: HTTP ${response.status}`);
      return response;
    };
    const index: {
      location: string;
      sidecar: { id: string };
      digest: string;
    }[] = await (await get("packages/index.json")).json();
    const guests = [];
    for (const { location, sidecar, digest } of index) {
      const body = await (await get(location)).blob();
      // Reject e.g. a static server's 200 HTML fallback in place of a component.
      const header = new DataView(await body.slice(0, 4).arrayBuffer());
      if (header.byteLength !== 4 || header.getUint32(0) !== 0x0061736d) {
        throw new Error(`${location} did not return a Wasm artifact`);
      }
      const gzip = await new Response(
        body.stream().pipeThrough(new CompressionStream("gzip")),
      ).blob();
      guests.push({
        id: sidecar.id,
        location,
        indexDigest: digest,
        servedDecodedBytes: body.size,
        recompressedGzipBytes: gzip.size,
      });
    }
    return guests;
  });
}
