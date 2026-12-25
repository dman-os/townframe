import { expect, test } from "@playwright/test";
import { watchFailures } from "./shell";

test("a theme is made, saved, applied and reached by its address, each on its own", async ({
  page,
}) => {
  test.slow();
  const failures = watchFailures(page);
  const button = (name: string) =>
    page.getByRole("button", { name, exact: true });
  const shell = page.locator(".ct-shell");
  const editor = page.locator("#theme-css");
  const title = page.locator("#theme-name");
  const entry = (name: string) => page.getByRole("article", { name });
  const fern = ".ct-shell { --library-test: fern; }";
  const moss = ".ct-shell { --library-test: moss; }";

  // A first visit, with nothing enabled by hand: Themes is on the list, and so is no way to change
  // the list.
  await page.goto("/");
  await button("Show Themes").click({ timeout: 60_000 });
  await expect(page).toHaveURL(
    /#\/tool\/org\.example\.dayframe\.themes\.open\.v1$/,
  );
  await expect(entry("Default")).toContainText("In use");
  await expect(button("Arrange Home")).toHaveCount(0);

  // Saving stores the theme at an address of its own, and restyles nothing.
  await button("New theme").click();
  await title.fill("Fern", { timeout: 60_000 });
  await editor.fill(fern);
  await button("Save as new theme").click();
  await expect(page).toHaveURL(/#\/datum\/.*\/via\//, { timeout: 30_000 });
  const address = page.url();
  await expect(editor).toHaveValue(fern);
  await expect(shell).toHaveCSS("--library-test", "");

  // The address alone brings it back after a reload, and a save over it keeps the address.
  await page.reload();
  await expect(editor).toHaveValue(fern, { timeout: 60_000 });
  await expect(title).toHaveValue("Fern");
  await editor.fill(moss);
  await button("Save this theme").click();
  await expect(page.getByText("Saved.", { exact: true })).toBeVisible();
  await expect(editor).toHaveValue(moss);
  await expect(page).toHaveURL(address);
  await expect(shell).toHaveCSS("--library-test", "");

  // The library shows what was saved. Applying is its own act, and it lasts.
  await button("Show Themes").click();
  await button("Apply Fern").click();
  await expect(shell).toHaveCSS("--library-test", "moss");
  await expect(entry("Fern")).toContainText("In use");
  await page.reload();
  await expect(shell).toHaveCSS("--library-test", "moss", { timeout: 60_000 });

  // A look that may fetch is refused with a reason, and what was applied stays.
  await page.goto(address);
  await expect(editor).toHaveValue(moss, { timeout: 60_000 });
  await editor.fill('@import "https://example.org/a.css";');
  await button("Apply this theme to the app").click();
  await expect(page.getByRole("alert")).toContainText("Not applied: `@import`");
  await expect(shell).toHaveCSS("--library-test", "moss");

  await button("Show Themes").click();
  await button("Apply Default").click();
  await expect(shell).toHaveCSS("--library-test", "");

  await page.evaluate(() => {
    location.hash = "#/tool/not_a_contract";
  });
  await expect(page.getByRole("alert")).toContainText(
    "a tool contract must be an NSID",
  );
  expect(failures).toEqual([]);
});

test("a preview shows a theme without letting it out", async ({ page }) => {
  const failures = watchFailures(page);
  await page.goto("/#/tool/org.example.dayframe.themes.open.v1");
  const canvas = (name: string) =>
    page
      .getByRole("article", { name })
      .locator(".miniature")
      .evaluate((el) =>
        getComputedStyle(el).getPropertyValue("--ct-color-canvas").trim(),
      );
  const shell = page.locator(".ct-shell");
  await page.getByRole("article", { name: "Sheets" }).waitFor({
    timeout: 60_000,
  });
  const [plain, sheets] = [await canvas("Default"), await canvas("Sheets")];
  expect(sheets).not.toBe(plain);
  await expect(shell).toHaveCSS("--ct-color-canvas", plain);
  // Nor does the applied theme get into the previews of the others.
  await page.getByRole("button", { name: "Apply Sheets", exact: true }).click();
  await expect(shell).toHaveCSS("--ct-color-canvas", sheets);
  expect(await canvas("Default")).toBe(plain);
  expect(failures).toEqual([]);
});

test("a compact Settings deep link keeps private details out of reload and browser state", async ({
  page,
}) => {
  test.slow();
  const failures = watchFailures(page);
  const address = "/#/tool/org.example.dayframe.settings.open.v1";
  await page.setViewportSize({ width: 420, height: 800 });
  await page.goto(address);
  const row = page.getByRole("button", { name: "Open Sample micro settings" });
  const detail = page.getByRole("button", {
    name: "Disable sample configuration flag",
  });
  await row.click({ timeout: 60_000 });
  await expect(detail).toBeVisible();
  await expect(page).toHaveURL(address);
  expect(await page.evaluate(() => history.state)).toMatch(
    /^daytxt:[\d.]+(?:e-\d+)?:\d+$/,
  );
  await page.goBack();
  await expect(row).toBeVisible();
  await page.goForward();
  await expect(detail).toBeVisible();
  await page.reload();
  await expect(row).toBeVisible({ timeout: 60_000 });
  await expect(detail).toHaveCount(0);
  await expect(page).toHaveURL(address);
  expect(failures).toEqual([]);
});
