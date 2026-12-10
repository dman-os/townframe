// Opt-in module for gui/driver.ts. See README.md for the laptop invocation.
import { arch, cpus, platform } from "node:os";
import type { Browser, BrowserContext, Locator, Page } from "@playwright/test";
import { sampleRendererIdle, servedGuestSizes } from "./probes.ts";

type Driver = {
  browser: Browser;
  context: BrowserContext;
  page: Page;
  goto: (route: string) => Promise<void>;
};

// Driver wall time through an observable outcome, including Playwright actionability and
// locator polling. This is neither the guest's execution time nor a paint timestamp.
async function observedMs(operation: () => Promise<void>) {
  const start = performance.now();
  await operation();
  return performance.now() - start;
}

export default async function benchmark({
  browser,
  context,
  page,
  goto,
}: Driver) {
  if (browser.browserType().name() !== "chromium") {
    throw new Error("The micro_lab benchmark needs --browser chromium for CDP");
  }
  page.setDefaultTimeout(120_000);
  const cdp = await context.newCDPSession(page);
  const lab = page.getByRole("region", { name: "Lab panel", exact: true });
  const show = page.getByRole("button", {
    name: "Show Lab panel",
    exact: true,
  });
  const hide = page.getByRole("button", {
    name: "Hide Lab panel",
    exact: true,
  });
  const button = (name: string) =>
    lab.getByRole("button", { name, exact: true });
  const open = button("Open Large diff");
  const back = button("Back");
  const numbers = lab.locator(
    'pre[data-diff-type="single"] [data-column-number]',
  );

  const clickToVisible = (control: Locator, result: Locator) =>
    observedMs(async () => {
      await control.click();
      await result.waitFor({ state: "visible" });
    });

  // Locator.count crosses the open mount roots (document.querySelectorAll does not).
  // CDP counters include the shell/layout and browser allocations; use the same target
  // at each checkpoint. Don't force GC or divide these bytes by a supposed instance count.
  const snapshot = async () => {
    const [heap, dom, labPresentationElements, renderedLineNumbers] =
      await Promise.all([
        cdp.send("Runtime.getHeapUsage"),
        cdp.send("Memory.getDOMCounters"),
        lab.locator("[data-clay-presentation]").count(),
        numbers.count(),
      ]);
    return {
      labPresentationElements,
      renderedLineNumbers,
      isolateJsHeapUsedBytes: heap.usedSize,
      isolateBackingStorageBytes: heap.backingStorageSize,
      targetDomNodes: dom.nodes,
    };
  };

  try {
    const layoutReadyMs = await observedMs(async () => {
      // Layout contributes a shell route; Lab contributes a *panel to Layout*, not a route.
      await goto("dayframe.layout");
      await show.waitFor({ state: "visible" });
    });
    const layoutOnly = await snapshot();
    const rounds = [];
    const idle = [];
    for (let i = 0; i < 4; i++) {
      const showToExperimentListMs = await clickToVisible(show, open);
      const list = await snapshot();
      const openToDiffRowMs = await clickToVisible(open, numbers.first());
      const diff = await snapshot();
      if (i === 3) idle.push(await sampleRendererIdle(cdp, "large-diff"));
      const backToListMs = await clickToVisible(back, open);
      const hideToDetachedMs = await observedMs(async () => {
        await hide.click();
        await lab.waitFor({ state: "detached" });
        await show.waitFor({ state: "visible" });
      });
      rounds.push({
        sample: i === 0 ? "first-show" : `same-page-reshow-${i}`,
        showToExperimentListMs,
        openToDiffRowMs,
        backToListMs,
        hideToDetachedMs,
        list,
        diff,
        hidden: await snapshot(),
      });
    }

    idle.push(await sampleRendererIdle(cdp, "layout-after-hiding-lab"));

    // Separate journey on a re-show in the same page: the seeded change has a real
    // annotated file, and clicking its inline thread opens a writable conversation.
    const review = button("Open Mock review");
    const change = button("Open change Cap the retry backoff");
    const file = button("Open file src/retry.rs");
    const thread = button("Open thread on line 6");
    const comments = lab.getByRole("list", { name: "Comments", exact: true });
    const showToReviewListMs = await clickToVisible(show, review);
    const openToChangesMs = await clickToVisible(review, change);
    const changeToOverviewMs = await clickToVisible(change, file);
    const fileToInlineThreadMs = await clickToVisible(file, thread);
    idle.push(await sampleRendererIdle(cdp, "mock-review-file"));
    const threadToCommentsMs = await clickToVisible(thread, comments);
    const reply = "Benchmark reply to the seeded thread.";
    await lab.getByRole("textbox", { name: "Reply", exact: true }).fill(reply);
    const submitToCommentMs = await clickToVisible(
      button("Submit reply"),
      comments.getByText(reply, { exact: true }),
    );
    const mockReview = {
      showToReviewListMs,
      openToChangesMs,
      changeToOverviewMs,
      fileToInlineThreadMs,
      threadToCommentsMs,
      submitToCommentMs,
    };

    // These are natural activation fetches only. The separate inventory below uses
    // the real served index, after the journeys, even for guests we didn't activate.
    const packageFetches = await page.evaluate(() =>
      (performance.getEntriesByType("resource") as PerformanceResourceTiming[])
        .filter((entry) =>
          new URL(entry.name).pathname.endsWith(".component.wasm"),
        )
        .map(
          ({
            name,
            startTime,
            duration,
            transferSize,
            encodedBodySize,
            decodedBodySize,
          }) => ({
            path: new URL(name).pathname,
            startMsSinceNavigation: startTime,
            fetchMs: duration,
            transferBytes: transferSize,
            encodedBodyBytes: encodedBodySize,
            decodedBodyBytes: decodedBodySize,
          }),
        ),
    );
    for (const guest of ["layout", "lab"]) {
      const path = `/packages/${guest}.component.wasm`;
      if (!packageFetches.some((fetch) => fetch.path === path)) {
        throw new Error(`No activation resource timing for ${path}`);
      }
    }
    const guestSizes = await servedGuestSizes(page);
    console.log(
      JSON.stringify(
        {
          benchmark: "daytxt-web/sandboxed-micro-lab/v2",
          run: {
            date: new Date().toISOString(),
            chromium: browser.version(),
            viewport: page.viewportSize(),
            platform: platform(),
            arch: arch(),
            cpu: cpus()[0]?.model,
            url: page.url(),
          },
          measured: {
            layoutReadyMs,
            layoutOnly,
            rounds,
            mockReview,
            idle,
            packageFetches,
            guestSizes,
          },
          unavailable: {
            simultaneousLabScaling:
              "Layout exposes one Lab panel; re-shows are sequential on the same page.",
            perGuestMemory:
              "CDP isolate heap/backing store and DOM counters are not Lab RSS or guest linear memory.",
            guestTiming:
              "Click-to-visible does not isolate Wasm compile, instantiate, guest/host calls, or compositor paint.",
          },
        },
        null,
        2,
      ),
    );
  } finally {
    await cdp.detach();
  }
}
