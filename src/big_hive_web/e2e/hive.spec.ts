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

test("a document the hive founds in the worker keeps its identity and its data across a reload", async ({
  page,
}) => {
  const failures = watchFailures(page);
  const hive = page.getByRole("region", { name: /^Hive/ });
  const documents = hive.getByRole("list", { name: "Documents" });
  await page.goto("/");
  await expect(hive).toContainText("worker: ready", { timeout: 120_000 });

  await hive.getByRole("button", { name: "Create document" }).click();
  await expect(hive).toContainText(/result: created: [0-9a-f]{64}/);
  const document = await hive
    .getByRole("textbox", { name: "Document" })
    .inputValue();
  await expect(documents.getByRole("listitem")).toContainText([document]);

  const value = `hello ${Date.now()}`;
  await hive.getByLabel("Key").fill("greeting");
  await hive.getByLabel("Value").fill(value);
  await hive.getByRole("button", { name: "Write" }).click();
  await expect(hive).toContainText("result: written");

  // a reload starts the hive again, in a new worker behind the Web Lock, on the same OPFS files
  await page.reload();
  await expect(hive).toContainText("worker: ready", { timeout: 120_000 });
  await expect(documents.getByRole("listitem")).toHaveText([document]);
  await hive.getByRole("textbox", { name: "Document" }).fill(document);
  await hive.getByLabel("Key").fill("greeting");
  await hive.getByRole("button", { name: "Read" }).click();
  await expect(hive).toContainText(`result: value: ${value}`);
  await hive.getByLabel("Key").fill("absent");
  await hive.getByRole("button", { name: "Read" }).click();
  await expect(hive).toContainText("result: not found");
  expect(failures).toEqual([]);
});

test("the hive founds, writes and reads several documents at once in the worker without stalling", async ({
  page,
}) => {
  const failures = watchFailures(page);
  const hive = page.getByRole("region", { name: /^Hive/ });
  await page.goto("/");
  await expect(hive).toContainText("worker: ready", { timeout: 120_000 });

  // the worker answers only if no task held a snapshot while it waited for the writer
  await hive.getByRole("button", { name: "Race" }).click();
  await expect(hive).toContainText(
    "result: race ok: 8 writes on each of 2 documents, 2 more founded",
  );
  await expect(
    hive.getByRole("list", { name: "Documents" }).getByRole("listitem"),
  ).toHaveCount(4);
  expect(failures).toEqual([]);
});
