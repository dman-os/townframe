import { expect, test } from "@playwright/test";
import { watchFailures } from "./shell";

// Inspect assignment, not just rendered text: rendering the same controls inside
// the receiving root would look identical, but they would no longer be the supplier's.
test("the shell projects its panes and keeps keyboard navigation live through the rack", async ({
  page,
}) => {
  // First admission installs the bundled Lab before the shell becomes usable.
  test.setTimeout(180_000);
  const failures = watchFailures(page);
  // Exercise the standalone rack: a normal browser tab supplies its own
  // traversal buttons (covered by frame.spec.ts and shell.spec.ts).
  await page.addInitScript(() => {
    const media = window.matchMedia.bind(window);
    window.matchMedia = (query) =>
      media(query === "(display-mode: browser)" ? "not all" : query);
  });
  await page.goto("/");
  await expect(page.locator('html[data-daytxt-node="connected"]')).toHaveCount(
    1,
    { timeout: 120_000 },
  );
  await page
    .getByRole("button", { name: "Show Settings", exact: true })
    .click();
  const row = page.getByRole("button", { name: "Open Sample micro settings" });
  await expect(row).toBeVisible();
  const list = page.locator('slot[name="list"]');
  await expect(list).toHaveCount(1);
  const assigned = (outlet: HTMLSlotElement) =>
    outlet.assignedElements().map((el) => ({
      name: el.slot,
      direct:
        el.parentNode === (outlet.getRootNode() as ShadowRoot).host &&
        el.assignedSlot === outlet,
    }));
  expect(await list.evaluate(assigned)).toEqual([
    { name: "list", direct: true },
  ]);
  await row.focus();
  await row.press("Enter");
  const details = page.locator('slot[name="details"]');
  await expect(details).toHaveCount(1);
  expect(await details.evaluate(assigned)).toEqual([
    { name: "details", direct: true },
  ]);
  await expect(row).toHaveAttribute("aria-current", "true");
  await expect(row).toBeFocused();
  await page.getByRole("button", { name: "Hide sidebar" }).click();
  const back = page.getByRole("button", { name: "Back", exact: true });
  const group = page.getByRole("group", { name: "Navigation", exact: true });
  const cluster = group.locator("slot:not([name])");
  await expect(cluster).toHaveCount(1);
  expect(await cluster.evaluate(assigned)).toEqual([
    { name: "", direct: true },
  ]);
  // Reconnect the very same frame. A double-delivered Back skips Settings and
  // lands at Home. Forward must stay mounted and become enabled after one step.
  await cluster.evaluate((el) => {
    const host = (el.getRootNode() as ShadowRoot).host;
    const parent = host.parentNode;
    if (!parent) throw new Error("the rack must be mounted before reconnect");
    const next = host.nextSibling;
    host.remove();
    parent.insertBefore(host, next);
  });
  await back.focus();
  await back.press("Enter");
  await expect(row).toBeVisible();
  await expect(row).not.toHaveAttribute("aria-current", "true");
  await expect(details).toHaveCount(0);
  await expect(back).toBeFocused();
  await expect(
    page.getByRole("button", { name: "Forward", exact: true }),
  ).toBeEnabled();
  // Native fallback (not the MDK's unavailable-provider chrome). Put the same
  // supplier back before causing any further renderer edits.
  const fallback = await list.evaluate((el: HTMLSlotElement) => {
    const [item] = el.assignedElements();
    const parent = (el.getRootNode() as ShadowRoot).host;
    const next = item.nextSibling;
    item.remove();
    const shown =
      !el.assignedElements().length &&
      !!el.firstElementChild?.getClientRects().length;
    parent.insertBefore(item, next);
    return (
      shown &&
      el.assignedElements()[0] === item &&
      !el.firstElementChild?.getClientRects().length
    );
  });
  expect(fallback).toBe(true);
  expect(failures).toEqual([]);
});
