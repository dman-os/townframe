import { expect, test } from "@playwright/test";
import { watchFailures } from "./shell";

test("an arranged tool and a saved view survive reload; reading CSS does not apply it", async ({
  page,
}) => {
  test.slow();
  const failures = watchFailures(page);
  const button = (name: string) =>
    page.getByRole("button", { name, exact: true });
  await page.goto("/?enable=all");
  await button("Open Cabinet").click({ timeout: 60000 });
  await button("New drawer").click();
  await expect(button("New note")).toBeVisible({ timeout: 30000 });
  await button("Show Home").click();
  await button("Arrange Home").click();
  await button("Create profile").last().click();
  await button("Pin Theme Lab").click();
  await button("Create and pin Themes").click();
  await expect(button("Show Themes")).toBeVisible();
  await button("Done").click();
  await button("Open Theme Lab").click();
  await expect(page).toHaveURL(
    /#\/tool\/org.example.dayframe.themelab.editor.v1$/,
  );
  const shell = page.locator(".ct-shell");
  const css = ".ct-shell { --library-test: fern; }";
  const editor = page.locator("#theme-css");
  await editor.fill(css);
  await button("Apply theme").click();
  await expect(button("Apply theme")).toBeDisabled();
  await expect(shell).toHaveCSS("--library-test", "fern");
  await expect(shell).toHaveCSS("overflow", "clip");
  await button("Show Themes").click();
  await expect(page).toHaveURL(/#\/view\/dtxt%3Adatum%3A/);
  const address = page.url();
  // Even a view stored alongside the selected profile must get source consent.
  await expect(button("Read themes")).toBeVisible();
  await expect(shell).toHaveCSS("overflow", "clip");
  await expect(button("Save current theme")).toHaveCount(0);
  await button("Read themes").click();
  await page.getByRole("textbox", { name: "Theme name" }).fill("Fern");
  await button("Save current theme").click();
  await expect(button("Apply Fern")).toBeVisible({ timeout: 15000 });
  await page.goBack();
  await expect(editor).toHaveValue(css);
  await expect(shell).toHaveCSS("overflow", "clip");
  await editor.fill("");
  await button("Apply theme").click();
  await expect(button("Apply theme")).toBeDisabled();
  await page.goForward();
  await expect(page).toHaveURL(address);
  await page.reload();
  await button("Read themes").click({ timeout: 60_000 });
  await expect(button("Apply Fern")).toBeVisible();
  await expect(shell).toHaveCSS("--library-test", "");
  await button("Show Theme Lab").click();
  await expect(editor).toHaveValue("");
  await page.goBack();
  await button("Read themes").click();
  await button("Apply Fern").click();
  await expect(shell).toHaveCSS("--library-test", "fern");
  await expect(page.getByText("Theme applied.", { exact: true })).toBeVisible();
  await page.goForward();
  await expect(editor).toHaveValue(css);
  await page.evaluate(() => {
    location.hash = "#/tool/not_a_contract";
  });
  await expect(page.getByRole("alert")).toContainText(
    "a tool contract must be an NSID",
  );
  await expect(editor).toHaveCount(0);

  // Unpinning must neither delete the view nor grant future reads through its URL.
  await button("Show Home").click();
  await button("Arrange Home").click();
  await button("Unpin").last().click();
  await expect(button("Show Themes")).toHaveCount(0);
  await page.goto(address);
  await expect(button("Read themes")).toBeVisible();
  await expect(button("Apply Fern")).toHaveCount(0);
  await button("Read themes").click();
  await expect(button("Apply Fern")).toBeVisible();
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
