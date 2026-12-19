import { expect, type Page, test } from "@playwright/test";

// The durable blob store on OPFS, in a dedicated worker, read from the steps the page lists. A Rust
// panic surfaces as a page or worker error, so any page or console error fails the test.
const watchFailures = (page: Page) => {
  const failures: string[] = [];
  page.on("pageerror", (error) => failures.push(`pageerror: ${error.message}`));
  page.on("console", (message) => {
    if (message.type() === "error") failures.push(`console: ${message.text()}`);
  });
  return failures;
};

test("blobs and tags survive a close, a reopen and a reload, and a partial download resumes", async ({
  page,
}) => {
  const failures = watchFailures(page);
  await page.goto("/");
  const status = page.locator("#status");
  const steps = page.getByRole("listitem");

  await expect(status).toHaveText("ok", { timeout: 5 * 60_000 });
  await expect(steps).toHaveText([
    "the page is refused OPFS with Unsupported",
    /^the page asked storage\.persist\(\) \(granted: (true|false)\)$/,
    "the worker holds the leader lock",
    /^storage persisted: (true|false)$/,
    "a 3 MiB stream imported while timers kept firing",
    "a tag was set",
    "half of a second blob imported",
    "the store closed",
    "the store reopened with its blob, tag and partial blob",
  ]);

  // a reload starts the worker again, behind the Web Lock, on the same OPFS files
  await page.reload();
  await expect(status).toHaveText("ok", { timeout: 5 * 60_000 });
  await expect(steps).toHaveText([
    "the page is refused OPFS with Unsupported",
    /^the page asked storage\.persist\(\) \(granted: (true|false)\)$/,
    "the worker holds the leader lock",
    /^storage persisted: (true|false)$/,
    "the blob and its tag are there after a reload",
    "the partial download resumed after a reload and completed",
  ]);
  expect(failures).toEqual([]);
});
