import { expect, type Page, test } from "@playwright/test";

// The node booted in a dedicated worker, read from the steps the page lists. A Rust panic surfaces
// as a worker error the page reports, and any page or console error fails the test.
const watchFailures = (page: Page) => {
  const failures: string[] = [];
  page.on("pageerror", (error) => failures.push(`pageerror: ${error.message}`));
  page.on("console", (message) => {
    if (message.type() === "error") failures.push(`console: ${message.text()}`);
  });
  return failures;
};

test("a node boots in the worker, answers node info in process, stops, and is the same node after a reload", async ({
  page,
}) => {
  const failures = watchFailures(page);
  await page.goto("/");
  const status = page.locator("#status");
  const steps = page.getByRole("listitem");

  await expect(status).toHaveText("ok", { timeout: 5 * 60_000 });
  await expect(steps).toHaveText([
    "the worker holds the leader lock",
    "the node booted",
    /^node info answered in process: node [0-9a-f]{64}, no peers$/,
    "the node stopped",
  ]);
  const first = (await steps.nth(2).textContent())!;

  // a reload starts the worker again, behind the Web Lock, on the same OPFS files and the same key
  await page.reload();
  await expect(status).toHaveText("ok", { timeout: 5 * 60_000 });
  await expect(steps).toHaveText([
    "the worker holds the leader lock",
    "the node booted",
    first,
    "the node stopped",
  ]);
  expect(failures).toEqual([]);
});

test("an ephemeral node boots only when the page asks for one", async ({
  page,
}) => {
  const failures = watchFailures(page);
  await page.goto("/?ephemeral");
  await expect(page.locator("#status")).toHaveText("ok", {
    timeout: 5 * 60_000,
  });
  await expect(page.getByRole("listitem")).toHaveText([
    "the worker holds the leader lock",
    "the node booted (ephemeral)",
    /^node info answered in process: node [0-9a-f]{64}, no peers$/,
    "the node stopped",
  ]);
  expect(failures).toEqual([]);
});

test("a page holds a client of the node over a MessagePort: node info, and a document created in the default drawer and read back", async ({
  page,
}) => {
  const failures = watchFailures(page);
  await page.goto("/?ephemeral&port");
  await expect(page.locator("#status")).toHaveText("ok", {
    timeout: 5 * 60_000,
  });
  await expect(page.getByRole("listitem")).toHaveText([
    "the worker holds the leader lock",
    "the node booted (ephemeral)",
    "the node serves the page's port",
    /^the page asked node info over the port: node [0-9a-f]{64}$/,
    "the page created a document in the default drawer",
    "the page read the document back",
    "the node stopped",
  ]);
  expect(failures).toEqual([]);
});
