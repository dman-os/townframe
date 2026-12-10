import { expect, type Page, test } from "@playwright/test";

const PAGE_TIMEOUT = 5 * 60_000;
const pagePersisted =
  /^the page asked storage\.persist\(\) \(granted: (true|false)\)$/;
const workerLocked = "the worker holds the wflow-web Web Lock";
const storeLaws = [
  "laws: OPFS log store passed",
  "laws: OPFS snap store passed",
  "laws: OPFS materialized store and rebuild passed",
];
const settledReceiptPrefix = "reload: settled receipt: ";
const unchangedReceiptPrefix =
  "settled reload: receipt unchanged without another signal; durable_effect calls = 0: ";

type Receipt = {
  incarnation: number;
  target: { wflow_key: string; pin: string | null };
  admitted_lsn: number;
  settled_lsn: number;
  steps: number;
  outcome: { Completed: string };
  retained_until_ms: number;
};

// Worker errors are delivered to the page's Worker.onerror handler and become `failed: ...` in
// #status. Checking that text during every poll makes worker and page failures reject immediately.
const watchFailures = (page: Page) => {
  const failures: string[] = [];
  page.on("pageerror", (error) => failures.push(`pageerror: ${error.message}`));
  page.on("console", (message) => {
    if (message.type() === "error") failures.push(`console: ${message.text()}`);
  });
  return failures;
};

const currentStatus = async (page: Page) => {
  const status = (await page.locator("#status").textContent()) ?? "";
  if (status.startsWith("failed: ")) throw new Error(status);
  return status;
};

const waitForStatus = async (
  page: Page,
  expected: "ready-to-reload" | "ok",
) => {
  await expect
    .poll(() => currentStatus(page), { timeout: PAGE_TIMEOUT })
    .toBe(expected);
};

const expectSteps = async (page: Page, expected: (string | RegExp)[]) => {
  let actual: string[] = [];
  await expect
    .poll(
      async () => {
        await currentStatus(page);
        actual = await page.getByRole("listitem").allTextContents();
        return actual;
      },
      { timeout: PAGE_TIMEOUT },
    )
    .toEqual(
      expected.map((step) => {
        if (typeof step === "string") return step;
        return expect.stringMatching(step);
      }),
    );
  return actual;
};

const parseReceipt = (step: string | undefined, prefix: string) => {
  if (!step?.startsWith(prefix)) {
    throw new Error(
      `missing receipt step with prefix ${JSON.stringify(prefix)}`,
    );
  }
  const serialized = step.slice(prefix.length);
  const receipt = JSON.parse(serialized) as Receipt;
  const result = {
    durable_effect: "recorded",
    after_signal: { received: { message: "hello from reload" } },
  };
  expect(receipt).toEqual({
    incarnation: 1,
    target: { wflow_key: "browser_recovery", pin: null },
    admitted_lsn: expect.any(Number),
    settled_lsn: expect.any(Number),
    steps: 3,
    outcome: { Completed: expect.any(String) },
    retained_until_ms: expect.any(Number),
  });
  expect(Number.isSafeInteger(receipt.admitted_lsn)).toBe(true);
  expect(Number.isSafeInteger(receipt.settled_lsn)).toBe(true);
  expect(Number.isSafeInteger(receipt.retained_until_ms)).toBe(true);
  expect(receipt.admitted_lsn).toBeGreaterThan(0);
  expect(receipt.settled_lsn).toBeGreaterThan(receipt.admitted_lsn);
  expect(receipt.retained_until_ms).toBeGreaterThan(0);
  expect(JSON.parse(receipt.outcome.Completed)).toEqual(result);
  return { receipt, serialized };
};

const waitForDedicatedWorker = (page: Page) =>
  page.waitForEvent("worker", {
    predicate: (worker) => new URL(worker.url()).pathname === "/worker.js",
    timeout: PAGE_TIMEOUT,
  });

test("OPFS reloads do not replay durable effects", async ({ page }) => {
  const failures = watchFailures(page);
  let workerStarts = 0;
  page.on("worker", (worker) => {
    if (new URL(worker.url()).pathname === "/worker.js") workerStarts += 1;
  });

  const firstWorker = waitForDedicatedWorker(page);
  await page.goto("/");
  await firstWorker;
  await waitForStatus(page, "ready-to-reload");
  await expectSteps(page, [
    pagePersisted,
    workerLocked,
    ...storeLaws,
    "first boot: browser-opfs admitted",
    "first boot: durable_effect calls = 1",
    "first boot: browser-opfs parked on browser-signal at step 1",
    "first boot: driver stopped cleanly",
    "reopen: durable_effect calls remained 1",
    "reopen: browser-opfs restored parked on browser-signal at step 1",
    "reopen: driver stopped cleanly",
  ]);
  expect(workerStarts).toBe(1);
  expect(failures).toEqual([]);

  // A fresh Playwright context retains OPFS across reloads. The next worker starts behind the same
  // Web Lock, restores the exact signal wait and settles without rerunning the durable effect.
  const parkedWorker = waitForDedicatedWorker(page);
  await page.reload();
  await parkedWorker;
  await waitForStatus(page, "ok");
  const parkedSteps = await expectSteps(page, [
    pagePersisted,
    workerLocked,
    ...storeLaws,
    "reload: duplicate submit returned AlreadyExists",
    "reload: no effect call in the new process while parked",
    "reload: browser-opfs restored parked on browser-signal at step 1",
    "reload: browser-signal delivered",
    /^reload: settled receipt: \{.*\}$/,
    "reload: driver stopped cleanly after settlement",
  ]);
  // The worker posts this receipt only after its second durable_effect_calls == 0 assertion.
  const parked = parseReceipt(
    parkedSteps.find((step) => step.startsWith(settledReceiptPrefix)),
    settledReceiptPrefix,
  );
  expect(workerStarts).toBe(2);
  expect(failures).toEqual([]);

  const settledWorker = waitForDedicatedWorker(page);
  await page.reload();
  await settledWorker;
  await waitForStatus(page, "ok");
  const settledSteps = await expectSteps(page, [
    pagePersisted,
    workerLocked,
    ...storeLaws,
    "settled reload: duplicate submit returned AlreadyExists",
    /^settled reload: receipt unchanged without another signal; durable_effect calls = 0: \{.*\}$/,
    "settled reload: driver stopped cleanly",
  ]);
  const settled = parseReceipt(
    settledSteps.find((step) => step.startsWith(unchangedReceiptPrefix)),
    unchangedReceiptPrefix,
  );
  expect(settled.serialized).toBe(parked.serialized);
  expect(settled.receipt).toEqual(parked.receipt);
  expect(workerStarts).toBe(3);
  expect(failures).toEqual([]);
});
