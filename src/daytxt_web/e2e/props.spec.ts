import { expect, test } from "@playwright/test";
import { openLifecycle, watchFailures } from "./shell";

test("a discovered view receives independent inputs and explicitly delegates a selection", async ({
  page,
}) => {
  const failures = watchFailures(page);
  const button = (name: string) =>
    page.getByRole("button", { name, exact: true });
  await page.goto("/");
  await button("Open Settings").click({ timeout: 60_000 });
  await button("Open Micro lifecycle settings").click();
  for (const name of ["supplier", "cards", "counter"]) {
    await button(`Enable dayframe.${name} micro`).click();
    await expect(button(`Disable dayframe.${name} micro`)).toBeVisible();
  }
  const status = page.getByRole("status").filter({
    hasText: "dayframe.cards runtime:",
  });
  await expect(status).toHaveText("dayframe.cards runtime: Idle");
  await button("Open View inputs (fixture) settings").click();
  await expect(
    page.getByText("Discovered: Card", { exact: true }),
  ).toBeVisible();
  await button("Show cards").click();
  const a = button("Count A");
  const b = button("Count B");
  await expect(a).toHaveText("Alpha: 0");
  await expect(b).toHaveText("Beta: 0");
  await a.click();
  await expect(a).toHaveText("Alpha: 1");
  const original = await a.elementHandle();
  const bRenders = page.getByText(/^B renders: /);
  const before = await bRenders.innerText();
  const rename = button("Rename A");
  expect(await rename.evaluate((el) => el.assignedSlot?.name)).toBe("tools");
  await rename.click();
  await expect(a).toHaveText("Updated: 1");
  expect(await a.evaluate((el, old) => el === old, original)).toBe(true);
  await expect(bRenders).toHaveText(before);
  await button("Select A").click();
  await expect(b).toHaveText("Selected A: 0");
  await button("Fault cards").click();
  await expect(a).toHaveCount(0);
  await expect(button("Fault cards")).toBeVisible();
  await openLifecycle(page);
  await expect(status).toContainText(/Faulted/);
  await button("Open Counter (Wasm) settings").click();
  const counter = button("Increment Wasm counter");
  await counter.click();
  await expect(counter).toHaveText("1");
  expect(failures).toEqual([]);
});
