import { expect, test } from "@playwright/test";

// The storage substrate of a browser hive: two named in-memory SQLite databases, each migrated to
// the schema of the hive's four stores, with a write transaction, a snapshot, a rollback on drop
// and a reopened name all checked by the page itself (a failed check panics). A Rust panic
// surfaces as a page error, so any page or console error fails the test.
test("the browser opens SQLite databases and runs the hive's stores on them", async ({
  page,
}) => {
  const failures: string[] = [];
  page.on("pageerror", (error) => failures.push(`pageerror: ${error.message}`));
  page.on("console", (message) => {
    if (message.type() === "error") failures.push(`console: ${message.text()}`);
  });

  await page.goto("/");
  await expect(page.locator("#status")).toHaveText("ok", { timeout: 120_000 });
  await expect(page.locator("#steps li")).toHaveText([
    "migrated hive-a",
    "migrated hive-b",
    "part store opened",
    "committed write read back",
    "rolled back on drop",
    "databases are independent",
    "reopened name shares data",
  ]);
  expect(failures).toEqual([]);
});
