import { expect, type Page, test } from "@playwright/test";

// The browser hive's storage, driven through the page's own controls and read from what it
// shows. A Rust panic surfaces as a page error, so any page or console error fails the test.
const watchFailures = (page: Page) => {
  const failures: string[] = [];
  page.on("pageerror", (error) => failures.push(`pageerror: ${error.message}`));
  page.on("console", (message) => {
    if (message.type() === "error") failures.push(`console: ${message.text()}`);
  });
  return failures;
};

test("the browser opens in-memory SQLite databases and runs the hive's stores on them", async ({
  page,
}) => {
  const failures = watchFailures(page);
  await page.goto("/");

  const memory = page.getByRole("region", { name: "In-memory databases" });
  await expect(memory).toContainText("status: ok", { timeout: 120_000 });
  await expect(memory.getByRole("listitem")).toHaveText([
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

test("databases in the worker's OPFS pool keep their data across a reload", async ({
  page,
}) => {
  const failures = watchFailures(page);
  const persistent = page.getByRole("region", {
    name: /^Persistent databases/,
  });
  const write = async (database: string, key: string, value: string) => {
    await persistent.getByLabel("Database").fill(database);
    await persistent.getByLabel("Key").fill(key);
    await persistent.getByLabel("Value").fill(value);
    await persistent.getByRole("button", { name: "Write" }).click();
    await expect(persistent).toContainText("result: written");
  };
  const read = async (database: string, key: string) => {
    await persistent.getByLabel("Database").fill(database);
    await persistent.getByLabel("Key").fill(key);
    await persistent.getByRole("button", { name: "Read" }).click();
  };

  await page.goto("/");
  await expect(persistent).toContainText("worker: ready", { timeout: 120_000 });
  await write("hive-a", "greeting", `hello ${Date.now()}`);
  const written = await persistent.getByLabel("Value").inputValue();
  await write("hive-b", "greeting", "other database");

  await page.reload();
  await expect(persistent).toContainText("worker: ready", { timeout: 120_000 });
  await read("hive-a", "greeting");
  await expect(persistent).toContainText(`result: value: ${written}`);
  await read("hive-b", "greeting");
  await expect(persistent).toContainText("result: value: other database");
  await read("hive-a", "absent");
  await expect(persistent).toContainText("result: not found");
  expect(failures).toEqual([]);
});
