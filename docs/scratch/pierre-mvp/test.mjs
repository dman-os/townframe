import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { readdirSync, readFileSync } from "node:fs";

const require = createRequire(import.meta.url);
const { chromium } = require(process.env.PLAYWRIGHT_CORE || "playwright-core");
const base = process.env.PIERRE_URL ||
  `http://127.0.0.1:${process.env.PORT || process.env.PASEO_PORT}`;
const expected = {
  pair: ["rust", "quickjs"],
  rust: ["rust"],
  quickjs: ["quickjs"],
  browser: ["browser"],
};
const runs = (process.env.RUNS ?? "pair,rust,quickjs,browser").split(",");
const files = Number(process.env.FILES ?? 128);
const isolated = new Map();
const frame = (page) =>
  page.evaluate(async () => {
    for (let i = 0; i < 10; i++) await new Promise(requestAnimationFrame);
  });
const percentile = (a, n) =>
  a.toSorted((x, y) => x - y)[Math.ceil(a.length * n) - 1];

async function memory(browser) {
  const cdp = await browser.newBrowserCDPSession();
  const { processInfo } = await cdp.send("SystemInfo.getProcessInfo");
  await cdp.detach();
  const root = processInfo.find((p) => p.type === "browser").id;
  const rss = { Rss: 0, Pss: 0, Private_Dirty: 0 };
  const visited = new Set();
  function check(pid) {
    if (visited.has(pid)) return;
    visited.add(pid);
    const rollup = readFileSync(`/proc/${pid}/smaps_rollup`, "utf8");
    for (const key of Object.keys(rss)) {
      rss[key] += Number(
        rollup.match(new RegExp(`^${key}:\\s+(\\d+)`, "m"))[1],
      );
    }
    for (const thread of readdirSync(`/proc/${pid}/task`)) {
      for (
        const child of readFileSync(
          `/proc/${pid}/task/${thread}/children`,
          "utf8",
        ).trim().split(/\s+/)
      ) if (child) check(Number(child));
    }
  }
  check(root);
  return { processes: visited.size, KiB: rss };
}
for (const mode of runs) {
  const browser = await chromium.launch();
  try {
    const page = await browser.newPage({
      viewport: { width: mode === "pair" ? 1360 : 738, height: 900 },
    });
    const errors = [];
    page.on("pageerror", (error) => errors.push(error.message));
    page.on("console", (message) => {
      if (message.type() === "error") errors.push(message.text());
    });
    await page.goto("about:blank");
    const blank = await memory(browser);
    await page.goto(`${base}/?run=${mode}&files=${files}`);
    await page.waitForFunction(
      () =>
        [...document.querySelectorAll(".output")].every((e) =>
          "ready" in e.dataset || "error" in e.dataset
        ) && document.querySelector(".output"),
      null,
      { timeout: 30000 },
    );
    assert.deepEqual(errors, [], `${mode} console errors`);
    const names = expected[mode];
    const snapshots = [];
    for (const fraction of [0, 0.01, 0.2, 0.55, 1, 0.02, 0]) {
      await page.evaluate((f) => {
        for (const r of Object.values(experiment)) r.jump(f);
      }, fraction);
      await frame(page);
      const sample = await page.evaluate(() =>
        Object.fromEntries(
          Object.entries(experiment).map(([k, run]) => [k, run.sample()]),
        )
      );
      assert.deepEqual(Object.keys(sample).sort(), names.toSorted());
      for (const [name, result] of Object.entries(sample)) {
        assert(
          result.visible.length > 0,
          `${name} blank viewport at ${fraction}`,
        );
        assert(
          result.rendered <= 100,
          `${name} mounted ${result.rendered} rows`,
        );
        if (fraction === 1) {
          assert(
            result.visible.some((text) =>
              text.includes(`.${String(files).padStart(3, "0")}.`)
            ),
            `${name} never reached last file: ${JSON.stringify(result)}`,
          );
        }
      }
      snapshots.push({
        fraction,
        ...Object.fromEntries(
          Object.entries(sample).map((
            [name, { visible, ...rest }],
          ) => [name, {
            ...rest,
            first: visible[0],
            last: visible.at(-1),
            count: visible.length,
          }]),
        ),
      });
    }
    // Reflow the scrollers, exercise the observer path, and return to the measured viewport.
    const screen = page.viewportSize();
    await page.setViewportSize({
      width: screen.width + 160,
      height: screen.height + 120,
    });
    await frame(page);
    for (const name of names) {
      assert(
        await page.evaluate(
          (name) => experiment[name].sample().visible.length > 0,
          name,
        ),
        `${name} lost rows after resize`,
      );
    }
    await page.setViewportSize(screen);
    await frame(page);
    // Real wheel input rather than an in-page loop; record animation-frame gaps on the main thread.
    await page.evaluate(() => {
      window.frameDeltas = [];
      let last;
      function tick(ts) {
        if (last != null) frameDeltas.push(ts - last);
        last = ts;
        window.frameProbe = requestAnimationFrame(tick);
      }
      window.frameProbe = requestAnimationFrame(tick);
    });
    for (const name of names) {
      const box = await page.locator(`#${name}`).boundingBox();
      await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
      for (let i = 0; i < 12; i++) await page.mouse.wheel(0, 220);
    }
    await frame(page);
    assert.deepEqual(errors, []);
    const timings = await page.evaluate(() => {
      cancelAnimationFrame(window.frameProbe);
      return {
        frameDeltas,
        runners: Object.fromEntries(
          Object.entries(experiment).map((
            [name, { mountMs, stats }],
          ) => [name, { mountMs, stats }]),
        ),
      };
    });
    const gaps = timings.frameDeltas;
    const data = {
      mode,
      files,
      blank,
      resident: await memory(browser),
      frameSamples: gaps.length,
      frameP50Ms: percentile(gaps, .5),
      frameP95Ms: percentile(gaps, .95),
      framesAtLeast25Ms: gaps.filter((n) => n >= 25).length,
      snapshots,
      runners: timings.runners,
    };
    if (mode !== "pair") isolated.set(mode, snapshots);
    console.log(JSON.stringify(data));
    if (process.env.SCREENSHOT && mode === "pair") {
      await page.getByRole("button", { name: "Start", exact: true }).click();
      await frame(page);
      await page.screenshot({ path: process.env.SCREENSHOT });
    }
  } finally {
    await browser.close();
  }
}
if (isolated.has("browser")) {
  const control = isolated.get("browser").map((s) => s.browser);
  if (isolated.has("quickjs")) {
    assert.deepEqual(
      isolated.get("quickjs").map((s) => s.quickjs),
      control,
      "QuickJS upstream window differs from browser JS",
    );
  }
  if (isolated.has("rust")) {
    const rust = isolated.get("rust").map((s) => s.rust);
    // The port must agree on the scroll extent and leading code line. It needn't match the
    // exact clipping of a partly visible trailing row at a file boundary; report those deltas.
    const anchor = ({ top, height, first }) => ({ top, height, first });
    assert.deepEqual(
      rust.map(anchor),
      control.map(anchor),
      "Rust scroll anchors differ from browser JS",
    );
    const differences = rust.flatMap((actual, i) =>
      JSON.stringify(actual) === JSON.stringify(control[i]) ? [] : [{
        fraction: isolated.get("rust")[i].fraction,
        rust: actual,
        browser: control[i],
      }]
    );
    console.log(
      JSON.stringify({ kind: "rust-window-differences", differences }),
    );
  }
}
